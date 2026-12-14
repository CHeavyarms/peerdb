package connpostgres

import (
	"log/slog"
	"testing"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/log"

	"github.com/PeerDB-io/peerdb/flow/model"
	pkg_pg "github.com/PeerDB-io/peerdb/flow/pkg/postgres"
	"github.com/PeerDB-io/peerdb/flow/shared"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

func newUpdateTestSource(t *testing.T, omitBeforeImage bool, exclude map[string]struct{}) *PostgresCDCSource {
	t.Helper()
	if exclude == nil {
		exclude = map[string]struct{}{}
	}
	return &PostgresCDCSource{
		PostgresConnector: &PostgresConnector{
			logger:  log.NewStructuredLogger(slog.New(slog.DiscardHandler)),
			typeMap: shared.NewPostgresTypeMap(),
		},
		srcTableIDNameMapping: map[uint32]string{100: "public.posts"},
		tableNameMapping: map[string]model.SourceTableMapping{
			"public.posts": {Name: "posts", Exclude: exclude},
		},
		relationMessageMapping: model.RelationMessageMapping{
			100: {
				RelationID:   100,
				Namespace:    "public",
				RelationName: "posts",
				Columns: []*pglogrepl.RelationMessageColumn{
					{Flags: 1, Name: "id", DataType: pgtype.Int8OID, TypeModifier: -1},
					{Flags: 0, Name: "title", DataType: pgtype.TextOID, TypeModifier: -1},
					{Flags: 0, Name: "body", DataType: pgtype.TextOID, TypeModifier: -1},
				},
			},
		},
		omitUpdateBeforeImage: omitBeforeImage,
		internalVersion:       shared.InternalVersion_Latest,
	}
}

func TestProcessUpdateMessage_OmitBeforeImage(t *testing.T) {
	t.Run("skips FULL old tuple when no unchanged toast", func(t *testing.T) {
		src := newUpdateTestSource(t, true, nil)
		msg := &pglogrepl.UpdateMessage{
			RelationID:   100,
			OldTupleType: pglogrepl.UpdateMessageTupleTypeOld,
			OldTuple: &pglogrepl.TupleData{
				ColumnNum: 3,
				Columns: []*pglogrepl.TupleDataColumn{
					{DataType: 't', Data: []byte("1")},
					{DataType: 't', Data: []byte("old-title")},
					{DataType: 't', Data: []byte("old-body")},
				},
			},
			NewTuple: &pglogrepl.TupleData{
				ColumnNum: 3,
				Columns: []*pglogrepl.TupleDataColumn{
					{DataType: 't', Data: []byte("1")},
					{DataType: 't', Data: []byte("new-title")},
					{DataType: 't', Data: []byte("new-body")},
				},
			},
		}

		rec, err := processUpdateMessage(src, 1, msg, qProcessor{}, map[uint32]pkg_pg.CustomDataType{}, map[string]struct{}{})
		require.NoError(t, err)
		upd := rec.(*model.UpdateRecord[model.RecordItems])
		require.Zero(t, upd.OldItems.Len())
		require.Equal(t, types.QValueString{Val: "new-title"}, upd.NewItems.ColToVal["title"])
		require.Equal(t, types.QValueString{Val: "new-body"}, upd.NewItems.ColToVal["body"])
		require.Empty(t, upd.UnchangedToastColumns)
	})

	t.Run("backfills unchanged toast from FULL old tuple", func(t *testing.T) {
		src := newUpdateTestSource(t, true, nil)
		msg := &pglogrepl.UpdateMessage{
			RelationID:   100,
			OldTupleType: pglogrepl.UpdateMessageTupleTypeOld,
			OldTuple: &pglogrepl.TupleData{
				ColumnNum: 3,
				Columns: []*pglogrepl.TupleDataColumn{
					{DataType: 't', Data: []byte("1")},
					{DataType: 't', Data: []byte("old-title")},
					{DataType: 't', Data: []byte("large-toasted-body")},
				},
			},
			NewTuple: &pglogrepl.TupleData{
				ColumnNum: 3,
				Columns: []*pglogrepl.TupleDataColumn{
					{DataType: 't', Data: []byte("1")},
					{DataType: 't', Data: []byte("new-title")},
					{DataType: 'u'},
				},
			},
		}

		rec, err := processUpdateMessage(src, 2, msg, qProcessor{}, map[uint32]pkg_pg.CustomDataType{}, map[string]struct{}{})
		require.NoError(t, err)
		upd := rec.(*model.UpdateRecord[model.RecordItems])
		require.Zero(t, upd.OldItems.Len())
		require.Equal(t, types.QValueString{Val: "new-title"}, upd.NewItems.ColToVal["title"])
		require.Equal(t, types.QValueString{Val: "large-toasted-body"}, upd.NewItems.ColToVal["body"])
		require.Empty(t, upd.UnchangedToastColumns)
	})

	t.Run("preserves unchanged toast marker when both old and new have u", func(t *testing.T) {
		src := newUpdateTestSource(t, true, nil)
		msg := &pglogrepl.UpdateMessage{
			RelationID:   100,
			OldTupleType: pglogrepl.UpdateMessageTupleTypeOld,
			OldTuple: &pglogrepl.TupleData{
				ColumnNum: 3,
				Columns: []*pglogrepl.TupleDataColumn{
					{DataType: 't', Data: []byte("1")},
					{DataType: 't', Data: []byte("old-title")},
					{DataType: 'u'},
				},
			},
			NewTuple: &pglogrepl.TupleData{
				ColumnNum: 3,
				Columns: []*pglogrepl.TupleDataColumn{
					{DataType: 't', Data: []byte("1")},
					{DataType: 't', Data: []byte("new-title")},
					{DataType: 'u'},
				},
			},
		}

		rec, err := processUpdateMessage(src, 3, msg, qProcessor{}, map[uint32]pkg_pg.CustomDataType{}, map[string]struct{}{})
		require.NoError(t, err)
		upd := rec.(*model.UpdateRecord[model.RecordItems])
		require.Zero(t, upd.OldItems.Len())
		require.NotContains(t, upd.NewItems.ColToVal, "body")
		require.Contains(t, upd.UnchangedToastColumns, "body")
	})

	t.Run("key-only old tuple never backfills non-key nulls", func(t *testing.T) {
		for _, omit := range []bool{true, false} {
			src := newUpdateTestSource(t, omit, nil)
			msg := &pglogrepl.UpdateMessage{
				RelationID:   100,
				OldTupleType: pglogrepl.UpdateMessageTupleTypeKey,
				OldTuple: &pglogrepl.TupleData{
					ColumnNum: 3,
					Columns: []*pglogrepl.TupleDataColumn{
						{DataType: 't', Data: []byte("1")},
						{DataType: 'n'},
						{DataType: 'n'},
					},
				},
				NewTuple: &pglogrepl.TupleData{
					ColumnNum: 3,
					Columns: []*pglogrepl.TupleDataColumn{
						{DataType: 't', Data: []byte("2")},
						{DataType: 't', Data: []byte("new-title")},
						{DataType: 'u'},
					},
				},
			}

			rec, err := processUpdateMessage(src, 4, msg, qProcessor{}, map[uint32]pkg_pg.CustomDataType{}, map[string]struct{}{})
			require.NoError(t, err)
			upd := rec.(*model.UpdateRecord[model.RecordItems])
			require.NotContains(t, upd.NewItems.ColToVal, "body")
			require.Contains(t, upd.UnchangedToastColumns, "body")
		}
	})

	t.Run("nil old tuple preserves unchanged toast marker", func(t *testing.T) {
		src := newUpdateTestSource(t, true, nil)
		msg := &pglogrepl.UpdateMessage{
			RelationID: 100,
			NewTuple: &pglogrepl.TupleData{
				ColumnNum: 3,
				Columns: []*pglogrepl.TupleDataColumn{
					{DataType: 't', Data: []byte("1")},
					{DataType: 't', Data: []byte("new-title")},
					{DataType: 'u'},
				},
			},
		}

		rec, err := processUpdateMessage(src, 5, msg, qProcessor{}, map[uint32]pkg_pg.CustomDataType{}, map[string]struct{}{})
		require.NoError(t, err)
		upd := rec.(*model.UpdateRecord[model.RecordItems])
		require.Zero(t, upd.OldItems.Len())
		require.Contains(t, upd.UnchangedToastColumns, "body")
	})

	t.Run("excluded columns are never decoded or reintroduced", func(t *testing.T) {
		src := newUpdateTestSource(t, true, map[string]struct{}{"body": {}})
		msg := &pglogrepl.UpdateMessage{
			RelationID:   100,
			OldTupleType: pglogrepl.UpdateMessageTupleTypeOld,
			OldTuple: &pglogrepl.TupleData{
				ColumnNum: 3,
				Columns: []*pglogrepl.TupleDataColumn{
					{DataType: 't', Data: []byte("1")},
					{DataType: 't', Data: []byte("old-title")},
					{DataType: 't', Data: []byte("secret-body")},
				},
			},
			NewTuple: &pglogrepl.TupleData{
				ColumnNum: 3,
				Columns: []*pglogrepl.TupleDataColumn{
					{DataType: 't', Data: []byte("1")},
					{DataType: 't', Data: []byte("new-title")},
					{DataType: 'u'},
				},
			},
		}

		rec, err := processUpdateMessage(src, 6, msg, qProcessor{}, map[uint32]pkg_pg.CustomDataType{}, map[string]struct{}{})
		require.NoError(t, err)
		upd := rec.(*model.UpdateRecord[model.RecordItems])
		require.NotContains(t, upd.NewItems.ColToVal, "body")
		require.Empty(t, upd.UnchangedToastColumns)
	})

	t.Run("validates old tuple column count even when skipping decode", func(t *testing.T) {
		src := newUpdateTestSource(t, true, nil)
		msg := &pglogrepl.UpdateMessage{
			RelationID:   100,
			OldTupleType: pglogrepl.UpdateMessageTupleTypeOld,
			OldTuple: &pglogrepl.TupleData{
				ColumnNum: 2,
				Columns: []*pglogrepl.TupleDataColumn{
					{DataType: 't', Data: []byte("1")},
					{DataType: 't', Data: []byte("old-title")},
				},
			},
			NewTuple: &pglogrepl.TupleData{
				ColumnNum: 3,
				Columns: []*pglogrepl.TupleDataColumn{
					{DataType: 't', Data: []byte("1")},
					{DataType: 't', Data: []byte("new-title")},
					{DataType: 't', Data: []byte("new-body")},
				},
			},
		}

		_, err := processUpdateMessage(src, 7, msg, qProcessor{}, map[uint32]pkg_pg.CustomDataType{}, map[string]struct{}{})
		require.ErrorContains(t, err, "column-count mismatch")
	})
}
