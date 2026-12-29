package main

import (
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

// Deliberately use literal paths independent of the production prefix table.
func seedCatalog(t *testing.T, db *store) {
	t.Helper()
	c := loadedCollection()
	legacy := &etcdpb.CollectionInfo{ID: 11, Schema: c.info.GetSchema(), PartitionIDs: []int64{101, 100}}
	unloaded := testSegment(301)
	unloaded.CollectionID, unloaded.PartitionID = 11, 100
	unloaded.CommitTimestamp = 710
	compacted := testSegment(300)
	compacted.CreatedByCompaction = true
	for key, msg := range map[string]proto.Message{
		"root-coord/database/db-info/8":                            &etcdpb.DatabaseInfo{Id: 8, State: etcdpb.DatabaseState_DatabaseCreated},
		"root-coord/database/collection-info/8/10":                 &etcdpb.CollectionInfo{ID: 10, DbId: 8, Schema: &schemapb.CollectionSchema{Name: "collection"}, VirtualChannelNames: []string{testVC}},
		"root-coord/partitions/10/20":                              &etcdpb.PartitionInfo{PartitionID: 20, CollectionId: 10},
		"root-coord/partitions/10/21":                              &etcdpb.PartitionInfo{PartitionID: 21, CollectionId: 10, State: etcdpb.PartitionState_PartitionDropped},
		"root-coord/fields/10/100":                                 c.info.Schema.Fields[2],
		"root-coord/fields/10/102":                                 c.info.Schema.Fields[1],
		"root-coord/struct-array-fields/10/103":                    c.info.Schema.StructArrayFields[0],
		"root-coord/functions/10/120":                              &schemapb.FunctionSchema{Id: 120, Name: "function"},
		"root-coord/collection/11":                                 legacy,
		"field-index/10/5":                                         &indexpb.FieldIndex{IndexInfo: c.indexes[1]},
		"field-index/10/9":                                         &indexpb.FieldIndex{IndexInfo: c.indexes[0]},
		"field-index/10/6":                                         &indexpb.FieldIndex{IndexInfo: c.indexes[2]},
		"field-index/10/12":                                        &indexpb.FieldIndex{IndexInfo: c.indexes[4], Deleted: true},
		"segment-index/10/20/300/801":                              &indexpb.SegmentIndex{CollectionID: 10, PartitionID: 20, SegmentID: 300, BuildID: 801, IndexID: 5, State: commonpb.IndexState_Finished},
		"segment-index/10/20/300/802":                              &indexpb.SegmentIndex{CollectionID: 10, PartitionID: 20, SegmentID: 300, BuildID: 802, IndexID: 9, Deleted: true, State: commonpb.IndexState_InProgress},
		"datacoord-meta/s/10/20/300":                               compacted,
		"datacoord-meta/s/11/100/301":                              unloaded,
		"datacoord-meta/channel-cp/" + testVC:                      &msgpb.MsgPosition{ChannelName: testPC, Timestamp: 850},
		"querycoord-collection-loadinfo/10":                        c.load,
		"querycoord-partition-loadinfo/10/20":                      &querypb.PartitionLoadInfo{CollectionID: 10, PartitionID: 20, Status: querypb.LoadStatus_Loaded},
		"querycoord-replica/10/51":                                 c.replicas[1],
		"queryCoord-ReplicaMeta/55":                                &milvuspb.ReplicaInfo{ReplicaID: 55, CollectionID: 10},
		"streamingcoord-meta/pchannel/" + testPC:                   &streamingpb.PChannelMeta{Channel: &streamingpb.PChannelInfo{Name: testPC, Term: 4}},
		"streamingcoord-meta/broadcast-task/20":                    &streamingpb.BroadcastTask{State: streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE},
		"streamingnode-meta/wal/" + testPC + "/consume-checkpoint": &streamingpb.WALCheckpoint{TimeTick: 815, RecoveryMagic: 1},
	} {
		put(t, db, testMeta+"/"+key, encoded(t, msg))
	}
	compressor, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	require.NoError(t, err)
	target := encoded(t, &querypb.CollectionTarget{CollectionID: 10})
	put(t, db, testMeta+"/queryCoord-Collection-Target/10", compressor.EncodeAll(target, nil))
	require.NoError(t, compressor.Close())
	for key, value := range map[string]string{
		testMeta + "/root-coord/collection/99":                                 "\xe2\x9b\xbc",
		testMeta + "/root-coord/fields/10/999":                                 "\xe2\x9b\xbc",
		testMeta + "/queryCoord-ResourceGroup/gpu":                             "preserve",
		testMeta + "/streamingnode-meta/wal/" + testPC + "/another-checkpoint": "preserve",
		testMeta + "/session/version":                                          "3.0.8",
		testMeta + "/session/cluster_id":                                       "31",
		testMeta + "/session/id":                                               "18",
		testRoot + "/config/functionenablewritebeforematerialization":          "true",
		testRoot + "/config/datacoordimportenableidrangemsg":                   "false",
		testRoot + "/config/dataCoord.import.enableImportV3":                   "ignored",
		testRoot + "/config/unrelated":                                         "private",
		testRoot + "-other/metadata/session/mixcoord-8":                        "not in this cluster",
		testMeta + "2/session/querynode-1":                                     "ignored",
	} {
		put(t, db, key, []byte(value))
	}
}

func TestLoader(t *testing.T) {
	db := testStore(t)
	seedCatalog(t, db)
	r := newReport("check", testMeta, false)
	s, err := db.load(t.Context(), r)
	require.NoError(t, err)
	require.Zero(t, r.Blockers, "%v", r.Findings)
	require.Positive(t, r.Revision)
	require.Len(t, s.collections, 2)
	require.Equal(t, []int64{100, 101}, s.collections[11].partitions)
	require.Equal(t, int64(1), s.collections[11].info.GetDbId())
	require.Equal(t, []int64{20}, s.collections[10].partitions)
	require.Len(t, s.collections[10].info.GetSchema().GetFunctions(), 1)
	require.Len(t, s.builds[300], 1)
	require.Len(t, s.wal, 1)
	require.Equal(t, "3.0.8", s.version)
	require.Equal(t, map[string]string{"function.enableWriteBeforeMaterialization": "true", "dataCoord.import.enableIDRangeMsg": "false"}, s.gates)
	r.plan(t.Context(), s, false)
	require.Len(t, r.Changes, 3)
	config := plannedLoad(t, r)
	require.Len(t, config.Replicas, 2)
	require.Len(t, config.RequiredFields, 4)
	require.Equal(t, []int64{5, 9}, config.RequiredFields[1].IndexIds)
	require.Empty(t, config.RequiredFields[2].IndexIds)
	require.Equal(t, []int64{20}, config.PartitionIds)
	require.True(t, hasFinding(r, "session_version"))
	require.True(t, hasFinding(r, "version_gate"))
	require.Len(t, r.Checklist, 4)
	put(t, db, testMeta+"/streamingcoord-meta/pchannel/broken", []byte{255})
	r = newReport("check", testMeta, false)
	_, err = db.load(t.Context(), r)
	require.NoError(t, err)
	require.True(t, hasFinding(r, "invalid_metadata"))
}

func TestMalformedMetadata(t *testing.T) {
	for _, tc := range []struct {
		prefix, suffix string
		value          proto.Message
	}{
		{collectionPrefix, "1/10", &etcdpb.CollectionInfo{ID: 10, DbId: 99}},
		{collectionPrefix, "invalid/10", &etcdpb.CollectionInfo{ID: 10}},
		{collectionLoadPrefix, "wrong", &querypb.CollectionLoadInfo{CollectionID: 10}},
		{oldCollectionPrefix, "10", &etcdpb.CollectionInfo{ID: 10}},
		{partitionPrefix, "10/20", &etcdpb.PartitionInfo{PartitionID: 20, CollectionId: 11}},
		{fieldPrefix, "10/42", &schemapb.FieldSchema{FieldID: 43}},
	} {
		s := baseSnapshot()
		r := newReport("check", testMeta, false)
		err := s.decode(tc.prefix, tc.suffix, entry{key: "invalid", value: encoded(t, tc.value)}, r)
		require.Error(t, err)
	}
	s := baseSnapshot()
	r := newReport("check", testMeta, false)
	s.segments[300] = testSegment(300)
	require.Error(t, s.decode(segmentPrefix, "10/20/300", entry{value: encoded(t, testSegment(300))}, r))
	require.Error(t, s.decode(targetPrefix, "10", entry{value: []byte{0x28, 0xb5, 0x2f, 0xfd, 0xff}}, r))
	require.NoError(t, s.decode(targetPrefix, "10", entry{value: encoded(t, &querypb.CollectionTarget{CollectionID: 10})}, r))
}
