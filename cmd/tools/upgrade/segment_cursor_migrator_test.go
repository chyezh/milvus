package main

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

func testSegment(id int64) *datapb.SegmentInfo {
	return &datapb.SegmentInfo{
		ID: id, CollectionID: 10, PartitionID: 20, State: commonpb.SegmentState_Flushed,
		Level: datapb.SegmentLevel_L1, NumOfRows: 75, InsertChannel: testVC,
		StartPosition: &msgpb.MsgPosition{Timestamp: 23}, StorageVersion: 3,
		ManifestPath: `{"base_path":"a/b/c","ver":4,"size":321}`,
	}
}

func TestSegmentCursor(t *testing.T) {
	s := baseSnapshot()
	s.collections[10].load = nil // Unloaded collections may be loaded after upgrade.
	s.channelCP[testVC] = &msgpb.MsgPosition{Timestamp: 81}
	s.wal[testPC] = &streamingpb.WALCheckpoint{TimeTick: 75, RecoveryMagic: 1}
	for _, tc := range []struct {
		name string
		edit func(*datapb.SegmentInfo)
		want uint64
	}{
		{"ordinary", func(*datapb.SegmentInfo) {}, 23},
		{"committed import", func(seg *datapb.SegmentInfo) { seg.CommitTimestamp = 42 }, 42},
		{"compacted import", func(seg *datapb.SegmentInfo) { seg.CreatedByCompaction = true; seg.CommitTimestamp = 45 }, 45},
		{"missing position", func(seg *datapb.SegmentInfo) { seg.StartPosition = nil }, 75},
		{"compacted output", func(seg *datapb.SegmentInfo) { seg.CreatedByCompaction = true }, 75},
		{"compaction parents", func(seg *datapb.SegmentInfo) { seg.CompactionFrom = []int64{19} }, 75},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seg := testSegment(300)
			tc.edit(seg)
			s.segments[300] = seg
			raw := encoded(t, seg)
			raw = protowire.AppendVarint(protowire.AppendTag(raw, 1999, protowire.VarintType), 99)
			key := s.key(segmentPrefix, 10, 20, 300)
			s.raw[key] = entry{key: key, revision: 32, value: raw}
			r := planFor(t, s)
			require.Zero(t, r.Blockers)
			require.Len(t, r.Changes, 1)
			m := r.Changes[0]
			require.Equal(t, key, m.Key)
			require.True(t, bytes.HasPrefix(m.value, raw))
			field, wireType, n := protowire.ConsumeTag(m.value[len(raw):])
			require.Positive(t, n)
			require.Equal(t, protowire.Number(42), field)
			require.Equal(t, protowire.VarintType, wireType)
			var want, got datapb.SegmentInfo
			require.NoError(t, proto.Unmarshal(raw, &want))
			want.TransformStartAfterTimetick = tc.want
			require.NoError(t, proto.Unmarshal(m.value, &got))
			require.True(t, proto.Equal(&want, &got))
			s.segments[300] = &got
			require.Empty(t, planFor(t, s).Changes)
		})
	}
	seg := testSegment(301)
	seg.CreatedByCompaction = true
	for _, wal := range []uint64{0, 81, 95} {
		s.wal[testPC].TimeTick = wal
		cursor, _ := s.segmentCursor(seg)
		require.Equal(t, uint64(81), cursor)
	}
	delete(s.wal, testPC)
	cursor, _ := s.segmentCursor(seg)
	require.Equal(t, uint64(81), cursor)
	delete(s.collections, 10)
	s.segments[301] = seg
	require.Empty(t, planFor(t, s).Changes)
}

func TestCompactionFallback(t *testing.T) {
	s := baseSnapshot()
	parent, middle, child := testSegment(1), testSegment(2), testSegment(3)
	for _, v := range []*datapb.SegmentInfo{parent, middle} {
		v.State = commonpb.SegmentState_Dropped
		v.Compacted = true
	}
	middle.CompactionFrom = []int64{1}
	child.CompactionFrom = []int64{2}
	s.segments = map[int64]*datapb.SegmentInfo{1: parent, 2: middle, 3: child}
	s.channelCP[testVC] = &msgpb.MsgPosition{Timestamp: 80}
	require.Equal(t, map[int64]bool{1: true}, s.fallbackSegments())
	r := newReport("check", testMeta, false)
	r.planSegments(s)
	require.Len(t, r.Changes, 2)
	require.Contains(t, r.Changes[0].Reason, "fallback=true")
	parent.Compacted = false
	require.Empty(t, s.fallbackSegments())
	parent.Compacted = true
	middle.CompactionFrom = []int64{2}
	require.Empty(t, s.fallbackSegments())
	middle.CompactionFrom = []int64{1, 9999}
	require.Empty(t, s.fallbackSegments())
	middle.CompactionFrom = []int64{1}
	child.IsSorted = true
	require.False(t, s.compactionReady(child)) // Missing index IDs.
	c := s.collections[10]
	c.indexes = []*indexpb.IndexInfo{{CollectionID: 10, FieldID: 102, IndexID: 9}}
	build := &indexpb.SegmentIndex{CollectionID: 10, SegmentID: 3, IndexID: 9, BuildID: 10, State: commonpb.IndexState_Finished}
	s.builds[3] = []*indexpb.SegmentIndex{build}
	require.Empty(t, s.fallbackSegments())
	build.State = commonpb.IndexState_Failed
	require.False(t, s.compactionReady(child))
	child.IndexSummaries = []*datapb.SegmentIndexSummary{{IndexId: 9, BuildId: 11}}
	require.True(t, s.compactionReady(child))
	child.IsSorted = false
	lookup := &indexpb.SegmentIndex{CollectionID: 10, SegmentID: 3, IndexID: -100, BuildID: 15, State: commonpb.IndexState_Finished, IndexType: common.PKIndexTypeSTLSort}
	s.builds[3] = append(s.builds[3], lookup)
	require.False(t, s.compactionReady(child))
	lookup.IndexFileKeys = []string{"artifact"}
	require.True(t, s.compactionReady(child))
	delete(s.builds, 3)
	child.IndexSummaries = []*datapb.SegmentIndexSummary{{IndexId: -100, FieldId: 100, BuildId: 18, IndexType: common.PKIndexTypeSTLSort, HasArtifact: true}}
	child.ManifestHasIndex = true
	c.indexes[0].IndexParams = []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "JSON"}}
	require.True(t, s.compactionReady(child))
}

func TestOverlappingCompactionFrontiers(t *testing.T) {
	s := baseSnapshot()
	s.collections[10].indexes = nil
	for _, id := range []int64{1, 2, 3, 4, 5, 6, 7} {
		s.segments[id] = testSegment(id)
	}
	for _, id := range []int64{1, 2, 3, 7} {
		s.segments[id].State = commonpb.SegmentState_Dropped
		s.segments[id].Compacted = true
	}
	// An unready output selects 1. A sorted sibling covers both 1 and 2.
	// Exposing that sibling together with 1 would read 1 twice.
	s.segments[4].CompactionFrom = []int64{1}
	s.segments[5].CompactionFrom = []int64{1, 2}
	s.segments[5].IsSorted = true
	require.Equal(t, map[int64]bool{1: true, 2: true}, s.fallbackSegments())

	// A second partial overlap must be expanded in a subsequent pass.
	s.segments[6].CompactionFrom = []int64{2, 3}
	s.segments[6].IsSorted = true
	require.Equal(t, map[int64]bool{1: true, 2: true, 3: true}, s.fallbackSegments())
	// With one ancestor no longer available, cancel the originating
	// fallback instead of installing a partial parent set.
	s.segments[3].Compacted = false
	require.Empty(t, s.fallbackSegments())
	s.segments[3].Compacted = true
	s.segments[3].IsInvisible = true
	require.Empty(t, s.fallbackSegments())
	s.segments[3].IsInvisible = false
	s.segments[3].ManifestPath = ""
	require.Empty(t, s.fallbackSegments())
	s.segments[3].StorageVersion = 2
	require.Equal(t, map[int64]bool{1: true, 2: true, 3: true}, s.fallbackSegments())
	// An already covered descendant does not need another ancestor.
	s.segments[5].CompactionFrom = []int64{1}
	require.Equal(t, map[int64]bool{1: true}, s.fallbackSegments())
	// If every parent is still live the output was not fully published.
	s.segments[1].State = commonpb.SegmentState_Flushed
	require.Empty(t, s.fallbackSegments())
	// Once any input is retired, use the complete fallback set.
	s.segments[4].CompactionFrom = []int64{1, 2, 2}
	require.Equal(t, map[int64]bool{2: true, 3: true}, s.fallbackSegments())
}
