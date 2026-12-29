package main

import (
	"context"
	"fmt"
	"path"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

func (r *report) precheck(ctx context.Context, s *clusterSnapshot) {
	for id, c := range s.collections {
		state := c.info.GetState()
		if state != etcdpb.CollectionState_CollectionDropping && state != etcdpb.CollectionState_CollectionDropped &&
			c.info.GetSchema().GetEnableNamespace() {
			r.block("namespace", idPath(id), "Collection has enable_namespace=true", "Export and migrate namespace collections in 3.0 first.")
		}
		if !s.live(c) {
			continue
		}
		if c.info.GetSchema() == nil {
			r.block("invalid_schema", idPath(id), "Missing collection schema", "Repair RootCoord metadata in 3.0.")
		}
		for _, vc := range c.info.GetVirtualChannelNames() {
			r.checkChannel(s, vc)
		}
	}
	for name, meta := range s.pchannels {
		term := meta.GetChannel().GetTerm()
		for _, history := range meta.GetHistories() {
			term = max(term, history.GetTerm())
		}
		if meta.GetChannel().GetName() != path.Base(name) || term < 0 {
			r.block("pchannel", name, fmt.Sprintf("Invalid PChannel name %q or max term %d", meta.GetChannel().GetName(), term), "Repair the legacy PChannel topology in 3.0.")
		}
	}
	for name, cp := range s.wal {
		magic := cp.GetRecoveryMagic()
		stage := cp.GetAlterWalState().GetStage()
		if (magic != streamingpb.RecoveryMagicStreamingInitialized && magic != streamingpb.RecoveryMagicRecoveryStorageV2) || stage != streamingpb.AlterWALStage_NONE {
			r.block("wal_checkpoint", name, fmt.Sprintf("recovery_magic=%d alter_wal_state.stage=%s", magic, stage), "Finish AlterWAL and verify the WAL checkpoint in 3.0.")
		}
	}
	for key, task := range s.broadcasts {
		if task.GetState() == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_DONE || task.GetState() == streamingpb.BroadcastTaskState_BROADCAST_TASK_STATE_TOMBSTONE {
			continue
		}
		wire := task.GetMessage()
		msg := message.NewMutableMessageBeforeAppend(wire.GetPayload(), wire.GetProperties())
		r.block("broadcast", key, fmt.Sprintf("Pending %s broadcast (%s)", msg.MessageType(), task.GetState()),
			"Finish all broadcasts in 3.0. Legacy AlterLoadConfig can overwrite required_fields.")
		// An unreadable or encrypted message is already blocked above. Never
		// reach out to a key service during an offline check.
		props := wire.GetProperties()
		if _, encrypted := props["_ch"]; !encrypted && (props["_v"] == "1" || props["_v"] == "2") {
			hasNamespace, err := namespaceBroadcast(ctx, msg)
			if err != nil {
				r.block("invalid_broadcast", key, err.Error(), "Verify the persisted message in 3.0.")
			} else if hasNamespace {
				r.block("namespace", key, "Pending broadcast contains enable_namespace=true", "Resolve the namespace operation in 3.0.")
			}
		}
	}
	r.warn("session_version", s.meta+"/session/version", fmt.Sprintf("Persisted version %q", s.version),
		"3.0.8 and 3.0.0-beta share major.minor, but full semver gates 3.0.4 and 3.0.7 do not automatically advance on master.")
	for _, name := range gateNames {
		value, ok := s.gates[name]
		if !ok {
			value = "<absent>"
		}
		r.warn("version_gate", "config/"+config.FormatKey(name), fmt.Sprintf("%s=%q", name, value), "Review before startup. The tool does not write version gates.")
	}
	r.Checklist = []string{
		"Keep common.storage.useLoonFFI and StorageV3 settings consistent with 3.0.",
		"Verify minio.cloudProvider is not gcpnative.",
		"Keep streaming.pkindex.enabled=false.",
		"dataCoord.index.writeSegmentIndexToManifest defaults to true. Legacy segment-index rows remain readable without backfill.",
	}
}

func namespaceBroadcast(ctx context.Context, msg message.MutableMessage) (bool, error) {
	switch msg.MessageTypeWithVersion() {
	case message.MessageTypeCreateCollectionV1:
		create, err := message.AsMutableCreateCollectionMessageV1(msg)
		if err != nil {
			return false, err
		}
		body, err := create.Body(ctx)
		return body.GetCollectionSchema().GetEnableNamespace(), err
	case message.MessageTypeRestoreSnapshotV2:
		restore, err := message.AsMutableRestoreSnapshotMessageV2(msg)
		if err != nil {
			return false, err
		}
		body, err := restore.Body(ctx)
		return body.GetCollection().GetCollectionSchema().GetEnableNamespace(), err
	default:
		return false, nil
	}
}

func (r *report) checkChannel(s *clusterSnapshot, channel string) bool {
	cp := s.channelCP[channel]
	if cp.GetTimestamp() == 0 || funcutil.IsDroppedChannelCheckpoint(cp) {
		r.block("channel_checkpoint", s.meta+"/"+channelPrefix+"/"+channel, "Missing, dropped or zero checkpoint", "Flush in 3.0 and verify DataCoord checkpoints.")
		return false
	}
	return true
}

func (r *report) checkTask(key string, msg proto.Message) {
	var state fmt.Stringer
	var pending bool
	switch task := msg.(type) {
	case *datapb.CompactionTask:
		state = task.GetState()
		pending = state != datapb.CompactionTaskState_completed && state != datapb.CompactionTaskState_failed &&
			state != datapb.CompactionTaskState_timeout && state != datapb.CompactionTaskState_cleaned
	case *datapb.ImportJob:
		state = task.GetState()
		pending = state != internalpb.ImportJobState_Completed && state != internalpb.ImportJobState_Failed
	case *datapb.CopySegmentJob:
		state = task.GetState()
		pending = state != datapb.CopySegmentJobState_CopySegmentJobCompleted && state != datapb.CopySegmentJobState_CopySegmentJobFailed
	case *datapb.ExportSnapshotJob:
		state = task.GetState()
		pending = state != datapb.ExportSnapshotJobState_ExportSnapshotJobCompleted && state != datapb.ExportSnapshotJobState_ExportSnapshotJobFailed
	case interface{ GetState() indexpb.JobState }: // refresh, stats, analyze
		state = task.GetState()
		pending = state != indexpb.JobState_JobStateFinished && state != indexpb.JobState_JobStateFailed
	case *datapb.SnapshotInfo:
		state = task.GetState()
		pending = state == datapb.SnapshotState_SnapshotStatePending || state == datapb.SnapshotState_SnapshotStateDeleting
	case *indexpb.SegmentIndex:
		state = task.GetState()
		pending = state == commonpb.IndexState_Unissued || state == commonpb.IndexState_InProgress || state == commonpb.IndexState_Retry
	}
	if pending {
		r.block("datacoord_task", key, fmt.Sprintf("Unfinished task (%s)", state), "Wait for the DataCoord job to finish in 3.0.")
	}
}

func (r *report) checkStorage(key string, seg *datapb.SegmentInfo) bool {
	version, manifest := seg.GetStorageVersion(), seg.GetManifestPath()
	if version == 2 && manifest == "" {
		return true
	}
	if version == 3 {
		// The same pure Go parser backs packed.UnmarshalManifestPath.
		base, rev, err := storagev2.UnmarshalManifestPath(manifest)
		if err == nil && base != "" && rev > 0 {
			return true
		}
	}
	r.block("segment_storage", key, fmt.Sprintf("Unsupported storage version %d or invalid manifest", version),
		"Use StorageV2 with an empty manifest or StorageV3 with base_path and ver > 0.")
	return false
}
