package main

import (
	"fmt"
	"maps"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (r *report) planSegments(s *clusterSnapshot) {
	fallback := s.fallbackSegments()
	for _, id := range slices.Sorted(maps.Keys(s.segments)) {
		seg := s.segments[id]
		if !s.live(s.collections[seg.GetCollectionID()]) {
			continue
		}
		state := seg.GetState()
		if state == commonpb.SegmentState_SegmentStateNone || (state == commonpb.SegmentState_Dropped && !fallback[id]) {
			continue
		}
		key := s.key(segmentPrefix, seg.GetCollectionID(), seg.GetPartitionID(), id)
		if seg.GetLevel() == datapb.SegmentLevel_L0 {
			r.block("active_l0", key, fmt.Sprintf("collectionID=%d partitionID=%d segmentID=%d numOfRows=%d",
				seg.GetCollectionID(), seg.GetPartitionID(), id, seg.GetNumOfRows()), "Stop writes and complete L0 compaction in 3.0.")
			continue
		}
		if seg.GetIsFake() || state == commonpb.SegmentState_NotExist {
			continue
		}
		if state == commonpb.SegmentState_Growing || state == commonpb.SegmentState_Flushing ||
			state == commonpb.SegmentState_Importing || seg.GetIsImporting() {
			r.block("unflushed_segment", key, fmt.Sprintf("state=%s is_importing=%t", state, seg.GetIsImporting()), "Finish Flush and Import in 3.0.")
			continue
		}
		if state != commonpb.SegmentState_Flushed && !fallback[id] {
			continue
		}
		if !r.checkStorage(key, seg) || seg.GetTransformStartAfterTimetick() != 0 {
			continue
		}
		cursor, reason := s.segmentCursor(seg)
		if cursor == 0 {
			r.block("channel_checkpoint", key, "No safe cursor for channel "+seg.GetInsertChannel(), "Check the segment's insert channel and DataCoord checkpoint.")
			continue
		}
		before := s.raw[key]
		// Proto3 merges concatenated messages. Appending only the scalar
		// field preserves every other wire byte (including unknown fields).
		// Limit capacity to avoid changing the original backup buffer.
		raw := before.value
		value, err := proto.MarshalOptions{}.MarshalAppend(raw[:len(raw):len(raw)], &datapb.SegmentInfo{TransformStartAfterTimetick: cursor})
		if err != nil {
			r.block("invalid_segment", key, err.Error(), "Verify SegmentInfo metadata.")
			continue
		}
		r.Changes = append(r.Changes, mutation{
			Key: key, Action: putAction, before: before, value: value,
			Reason: fmt.Sprintf("transform_start_after_timetick=%d source=%s fallback=%t", cursor, reason, fallback[id]),
		})
	}
}

func (s *clusterSnapshot) segmentCursor(seg *datapb.SegmentInfo) (uint64, string) {
	if commit := seg.GetCommitTimestamp(); commit != 0 {
		return commit, "commit_timestamp"
	}
	if !seg.GetCreatedByCompaction() && len(seg.GetCompactionFrom()) == 0 {
		if start := seg.GetStartPosition().GetTimestamp(); start != 0 {
			return start, "start_position"
		}
	}
	vc := seg.GetInsertChannel()
	cp := s.channelCP[vc]
	if cp.GetTimestamp() == 0 || funcutil.IsDroppedChannelCheckpoint(cp) {
		return 0, ""
	}
	safe := cp.GetTimestamp()
	if wal := s.wal[funcutil.ToPhysicalChannel(vc)].GetTimeTick(); wal != 0 {
		safe = min(safe, wal)
	}
	return safe, "safe_channel_cursor"
}

// Match the default "either" PK readiness policy and all physical index IDs,
// including hidden indexes. A JSON flat index is logical only.
func (s *clusterSnapshot) compactionReady(seg *datapb.SegmentInfo) bool {
	if len(seg.GetCompactionFrom()) == 0 {
		return true
	}
	c := s.collections[seg.GetCollectionID()]
	schema := c.info.GetSchema()
	pk := indexparams.PKLookupFieldID(schema)
	pkReady := seg.GetIsSorted() || seg.GetIsSortedByNamespace() || typeutil.IsExternalCollection(schema)
	latest := make(map[int64]*indexpb.SegmentIndex)
	for _, task := range s.builds[seg.GetID()] {
		if task.GetCollectionID() == seg.GetCollectionID() && task.GetBuildID() >= latest[task.GetIndexID()].GetBuildID() {
			latest[task.GetIndexID()] = task
		}
	}
	finished := make(map[int64]bool)
	for _, summary := range seg.GetIndexSummaries() {
		id := summary.GetIndexId()
		if summary.GetBuildId() > latest[id].GetBuildID() {
			finished[id] = true
			delete(latest, id)
			if summary.GetFieldId() == pk && indexparams.IsPKLookupArtifact(id, pk, summary.GetIndexType()) &&
				summary.GetHasArtifact() && seg.GetManifestHasIndex() {
				pkReady = true
			}
		}
	}
	for id, task := range latest {
		if task.GetState() == commonpb.IndexState_Finished {
			finished[id] = true
			if id == -pk && pk > 0 && task.GetIndexType() == common.PKIndexTypeSTLSort && len(task.GetIndexFileKeys()) > 0 {
				pkReady = true
			}
		}
	}
	if !pkReady {
		return false
	}
	for _, idx := range c.indexes {
		field := typeutil.FindFieldSchemaByID(schema, idx.GetFieldID())
		if !finished[idx.GetIndexID()] && !indexparams.IsJSONFlatIndex(field.GetDataType(), idx.GetIndexParams()) {
			return false
		}
	}
	return true
}
