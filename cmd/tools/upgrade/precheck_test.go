package main

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

func TestSegmentGates(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*datapb.SegmentInfo)
		code string
	}{
		{"live delete", func(v *datapb.SegmentInfo) { v.Level = datapb.SegmentLevel_L0 }, "active_l0"},
		{"growing", func(v *datapb.SegmentInfo) { v.State = commonpb.SegmentState_Growing }, "unflushed_segment"},
		{"flushing", func(v *datapb.SegmentInfo) { v.State = commonpb.SegmentState_Flushing }, "unflushed_segment"},
		{"importing", func(v *datapb.SegmentInfo) { v.IsImporting = true }, "unflushed_segment"},
		{"legacy importing", func(v *datapb.SegmentInfo) { v.State = commonpb.SegmentState_Importing }, "unflushed_segment"},
		{"v1", func(v *datapb.SegmentInfo) { v.StorageVersion = 0 }, "segment_storage"},
		{"v1 alias", func(v *datapb.SegmentInfo) { v.StorageVersion = 1 }, "segment_storage"},
		{"v2 manifest", func(v *datapb.SegmentInfo) { v.StorageVersion = 2 }, "segment_storage"},
		{"v3 empty", func(v *datapb.SegmentInfo) { v.ManifestPath = "" }, "segment_storage"},
		{"v3 malformed", func(v *datapb.SegmentInfo) { v.ManifestPath = "not json" }, "segment_storage"},
		{"v3 wrong names", func(v *datapb.SegmentInfo) { v.ManifestPath = `{"base_path":"bucket","version":44}` }, "segment_storage"},
		{"v3 no path", func(v *datapb.SegmentInfo) { v.ManifestPath = `{"ver":2}` }, "segment_storage"},
		{"v3 zero", func(v *datapb.SegmentInfo) { v.ManifestPath = `{"base_path":"bucket","ver":0}` }, "segment_storage"},
		{"v3 negative", func(v *datapb.SegmentInfo) { v.ManifestPath = `{"base_path":"bucket","ver":-2}` }, "segment_storage"},
		{"v2 allowed", func(v *datapb.SegmentInfo) { v.StorageVersion = 2; v.ManifestPath = "" }, ""},
		{"already dropped", func(v *datapb.SegmentInfo) { v.State = commonpb.SegmentState_Dropped; v.Level = datapb.SegmentLevel_L0 }, ""},
		{"no state", func(v *datapb.SegmentInfo) {
			v.State = commonpb.SegmentState_SegmentStateNone
			v.Level = datapb.SegmentLevel_L0
		}, ""},
		{"fake", func(v *datapb.SegmentInfo) { v.IsFake = true; v.StorageVersion = 0 }, ""},
		{"sealed", func(v *datapb.SegmentInfo) { v.State = commonpb.SegmentState_Sealed }, ""},
		{"unrecognized channel", func(v *datapb.SegmentInfo) { v.CreatedByCompaction = true; v.InsertChannel = "other" }, "channel_checkpoint"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := baseSnapshot()
			seg := testSegment(300)
			tc.edit(seg)
			s.segments[300] = seg
			r := planFor(t, s)
			if tc.code == "" {
				require.Zero(t, r.Blockers)
			} else {
				require.True(t, hasFinding(r, tc.code), "%v", r.Findings)
				require.Equal(t, 1, r.Blockers)
				if tc.code == "active_l0" {
					require.Contains(t, r.Findings[0].Message, "collectionID=10 partitionID=20 segmentID=300 numOfRows=75")
				}
			}
		})
	}
}

func TestStreamingGates(t *testing.T) {
	s := baseSnapshot()
	c := s.collections[10]
	c.info.VirtualChannelNames = []string{testVC}
	for _, cp := range []*msgpb.MsgPosition{nil, {}, {Timestamp: funcutil.DroppedChannelCheckpointTimestamp}} {
		s.channelCP[testVC] = cp
		require.True(t, hasFinding(planFor(t, s), "channel_checkpoint"))
	}
	s.channelCP[testVC] = &msgpb.MsgPosition{Timestamp: 45}
	c.info.Schema.EnableNamespace = true
	require.True(t, hasFinding(planFor(t, s), "namespace"))
	c.info.State = etcdpb.CollectionState_CollectionDropping
	require.False(t, hasFinding(planFor(t, s), "namespace"))
	c.info.State = etcdpb.CollectionState_CollectionCreated
	c.info.Schema.EnableNamespace = false

	s.pchannels[testPC] = &streamingpb.PChannelMeta{Channel: &streamingpb.PChannelInfo{Name: "other", Term: 1}}
	require.True(t, hasFinding(planFor(t, s), "pchannel"))
	s.pchannels[testPC].Channel = &streamingpb.PChannelInfo{Name: testPC, Term: -1}
	require.True(t, hasFinding(planFor(t, s), "pchannel"))
	s.pchannels[testPC].Histories = []*streamingpb.PChannelAssignmentLog{{Term: 1}}
	s.wal[testPC] = &streamingpb.WALCheckpoint{RecoveryMagic: 8}
	require.True(t, hasFinding(planFor(t, s), "wal_checkpoint"))
	s.wal[testPC].RecoveryMagic = 1
	s.wal[testPC].AlterWalState = &streamingpb.AlterWALState{Stage: streamingpb.AlterWALStage_FLUSHING}
	require.True(t, hasFinding(planFor(t, s), "wal_checkpoint"))
	s.wal[testPC].AlterWalState = nil
	require.Zero(t, planFor(t, s).Blockers)
	s.wal[testPC].RecoveryMagic = 2
	require.Zero(t, planFor(t, s).Blockers)
}

func TestBroadcastGates(t *testing.T) {
	create := &msgpb.CreateCollectionRequest{CollectionSchema: &schemapb.CollectionSchema{EnableNamespace: true}}
	for _, tc := range []struct {
		kind      message.MessageTypeWithVersion
		body      proto.Message
		namespace bool
	}{
		{message.MessageTypeCreateCollectionV1, create, true},
		{message.MessageTypeRestoreSnapshotV2, &messagespb.RestoreSnapshotMessageBody{Collection: create}, true},
		{message.MessageTypeAlterLoadConfigV2, &messagespb.AlterLoadConfigMessageBody{}, false},
	} {
		t.Run(tc.kind.String(), func(t *testing.T) {
			s := baseSnapshot()
			task := &streamingpb.BroadcastTask{
				State:   streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_PENDING,
				Message: &messagespb.Message{Properties: map[string]string{"_t": fmt.Sprint(int(tc.kind.MessageType)), "_v": tc.kind.Version.String(), "_h": ""}, Payload: encoded(t, tc.body)},
			}
			s.broadcasts["task"] = task
			r := planFor(t, s)
			require.True(t, hasFinding(r, "broadcast"))
			require.Equal(t, tc.namespace, hasFinding(r, "namespace"), "%v", r.Findings)
			if tc.namespace {
				task.Message.Properties["_h"] = "invalid!header"
				require.True(t, hasFinding(planFor(t, s), "invalid_broadcast"))
			}
			task.Message.Properties["_v"] = "corrupt"
			require.Equal(t, 1, planFor(t, s).Blockers)
			task.State = streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE
			require.Zero(t, planFor(t, s).Blockers)
			task.State = streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE
			require.Zero(t, planFor(t, s).Blockers)
		})
	}
}

func TestDataCoordTaskGates(t *testing.T) {
	for _, tc := range []struct {
		prefix       string
		active, done proto.Message
	}{
		{"compaction-task", &datapb.CompactionTask{State: datapb.CompactionTaskState_meta_saved}, &datapb.CompactionTask{State: datapb.CompactionTaskState_completed}},
		{"import-job", &datapb.ImportJob{State: internalpb.ImportJobState_Uncommitted}, &datapb.ImportJob{State: internalpb.ImportJobState_Completed}},
		{"copy-segment-job", &datapb.CopySegmentJob{State: datapb.CopySegmentJobState_CopySegmentJobExecuting}, &datapb.CopySegmentJob{State: datapb.CopySegmentJobState_CopySegmentJobFailed}},
		{"external-collection-refresh-job", &datapb.ExternalCollectionRefreshJob{State: indexpb.JobState_JobStateInProgress}, &datapb.ExternalCollectionRefreshJob{State: indexpb.JobState_JobStateFinished}},
		{"export-snapshot-job", &datapb.ExportSnapshotJob{State: datapb.ExportSnapshotJobState_ExportSnapshotJobPublishing}, &datapb.ExportSnapshotJob{State: datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted}},
		{"stats-task", &indexpb.StatsTask{State: indexpb.JobState_JobStateRetry}, &indexpb.StatsTask{State: indexpb.JobState_JobStateFailed}},
		{"analyze-task", &indexpb.AnalyzeTask{State: indexpb.JobState_JobStateInit}, &indexpb.AnalyzeTask{State: indexpb.JobState_JobStateFinished}},
		{"snapshot", &datapb.SnapshotInfo{State: datapb.SnapshotState_SnapshotStatePending}, &datapb.SnapshotInfo{State: datapb.SnapshotState_SnapshotStateCommitted}},
		{"snapshot", &datapb.SnapshotInfo{State: datapb.SnapshotState_SnapshotStateDeleting}, &datapb.SnapshotInfo{State: datapb.SnapshotState_SnapshotStateCommitted}},
	} {
		t.Run(tc.prefix, func(t *testing.T) {
			s := baseSnapshot()
			r := newReport("check", testMeta, false)
			prefix := "datacoord-meta/" + tc.prefix
			for _, item := range []proto.Message{tc.done, tc.active} {
				e := entry{key: testMeta + "/" + prefix + "/9", value: encoded(t, item)}
				require.NoError(t, s.decode(prefix, "9", e, r))
			}
			require.Equal(t, 1, r.Blockers)
			require.Equal(t, "datacoord_task", r.Findings[0].Code)
		})
	}
	for _, state := range []commonpb.IndexState{commonpb.IndexState_InProgress, commonpb.IndexState_Unissued, commonpb.IndexState_Retry} {
		r := newReport("check", testMeta, false)
		r.checkTask("index", &indexpb.SegmentIndex{State: state})
		require.Equal(t, 1, r.Blockers)
	}
}
