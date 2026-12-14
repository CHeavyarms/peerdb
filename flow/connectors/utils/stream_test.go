package utils

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/PeerDB-io/peerdb/flow/generated/protos"
	"github.com/PeerDB-io/peerdb/flow/model"
	"github.com/PeerDB-io/peerdb/flow/shared/types"
)

func TestRecordToQRecordOrError_UpdateEmptyOldItemsProducesEmptyJSONObject(t *testing.T) {
	newItems := model.NewRecordItems(1)
	newItems.ColToVal["id"] = types.QValueInt64{Val: 42}

	rec := &model.UpdateRecord[model.RecordItems]{
		OldItems:             model.NewRecordItems(0),
		NewItems:             newItems,
		DestinationTableName: "posts",
		SourceTableName:      "public.posts",
	}

	entries, err := recordToQRecordOrError(1, rec, protos.DBType_CLICKHOUSE, false, model.StreamNumericTruncator{})
	require.NoError(t, err)
	require.Len(t, entries, 8)
	require.Equal(t, types.QValueString{Val: `{"id":42}`}, entries[3])
	require.Equal(t, types.QValueInt64{Val: 1}, entries[4])
	require.Equal(t, types.QValueString{Val: "{}"}, entries[5])
}
