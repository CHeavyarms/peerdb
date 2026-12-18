//go:build tilt

package connpostgres

import (
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/internal"
	"github.com/PeerDB-io/peerdb/flow/pkg/common"
	pkg_pg "github.com/PeerDB-io/peerdb/flow/pkg/postgres"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

func TestGetCustomDataTypes_SkipsUnusedTableArraysKeepsReferenced(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	pgCfg := internal.GetCatalogPostgresConfigFromEnv(ctx)
	connStr := fmt.Sprintf("postgres://%s:%s@%s:%d/%s",
		pgCfg.User, pgCfg.Password, pgCfg.Host, pgCfg.Port, pgCfg.Database)
	conn, err := pgx.Connect(ctx, connStr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(ctx) })

	schema := "cdt_" + strings.ToLower(common.RandomString(8))
	_, err = conn.Exec(ctx, "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = conn.Exec(ctx, fmt.Sprintf("DROP SCHEMA IF EXISTS %s CASCADE", schema))
	})

	stmts := []string{
		fmt.Sprintf(`CREATE TABLE %s.unused_tbl (id int PRIMARY KEY)`, schema),
		fmt.Sprintf(`CREATE TABLE %s.unused_part (id int) PARTITION BY RANGE (id)`, schema),
		fmt.Sprintf(`CREATE VIEW %s.unused_view AS SELECT 1 AS id`, schema),
		fmt.Sprintf(`CREATE MATERIALIZED VIEW %s.unused_mv AS SELECT 1 AS id`, schema),
		fmt.Sprintf(`CREATE TABLE %s.used_tbl (id int, name text)`, schema),
		fmt.Sprintf(`CREATE TABLE %s.holder (id int PRIMARY KEY, items %s.used_tbl[])`, schema, schema),
		fmt.Sprintf(`CREATE TABLE %s.used_dom_tbl (id int)`, schema),
		fmt.Sprintf(`CREATE DOMAIN %s.dom_over_tbl_arr AS %s.used_dom_tbl[]`, schema, schema),
		fmt.Sprintf(`CREATE TYPE %s.my_comp AS (a int, b text)`, schema),
		fmt.Sprintf(`CREATE TYPE %s.my_enum AS ENUM ('a', 'b')`, schema),
		fmt.Sprintf(`CREATE DOMAIN %s.my_dom AS int CHECK (VALUE > 0)`, schema),
	}
	for _, stmt := range stmts {
		_, err = conn.Exec(ctx, stmt)
		require.NoError(t, err, stmt)
	}

	lookupOID := func(typname string) uint32 {
		t.Helper()
		var oid uint32
		err := conn.QueryRow(ctx, `
			SELECT t.oid FROM pg_catalog.pg_type t
			JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
			WHERE n.nspname = $1 AND t.typname = $2
		`, schema, typname).Scan(&oid)
		require.NoError(t, err, "lookup type %s.%s", schema, typname)
		return oid
	}

	cdtMap, err := pkg_pg.GetCustomDataTypes(ctx, conn)
	require.NoError(t, err)

	// Unused table/partition/view/matview row-type arrays are skipped.
	for _, unused := range []string{"_unused_tbl", "_unused_part", "_unused_view", "_unused_mv"} {
		oid := lookupOID(unused)
		_, present := cdtMap[oid]
		require.False(t, present, "unused row-type array %s should be excluded", unused)
	}

	// Table row-type array referenced by a real column is preserved and maps to ArrayString.
	usedArrOID := lookupOID("_used_tbl")
	usedArr, ok := cdtMap[usedArrOID]
	require.True(t, ok, "referenced table row-type array _used_tbl must be preserved")
	require.Equal(t, byte(','), usedArr.Delim)
	require.Equal(t, types.QValueKindArrayString, CustomTypeToQKind(usedArr, shared.InternalVersion_Latest))

	// Table row-type array referenced by a domain is preserved.
	usedDomArrOID := lookupOID("_used_dom_tbl")
	_, ok = cdtMap[usedDomArrOID]
	require.True(t, ok, "domain-referenced table row-type array _used_dom_tbl must be preserved")

	// Standalone composites, enums, domains and their arrays are all preserved.
	for _, kept := range []string{"my_comp", "_my_comp", "my_enum", "_my_enum", "my_dom", "_my_dom", "dom_over_tbl_arr"} {
		oid := lookupOID(kept)
		_, present := cdtMap[oid]
		require.True(t, present, "custom type %s must be preserved", kept)
	}
}
