package main

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Relative to metaRoot. Keep in sync with the RootCoord, DataCoord,
// QueryCoord and streaming catalogs. Config is relative to rootPath instead.
const (
	dbPrefix             = "root-coord/database/db-info"
	collectionPrefix     = "root-coord/database/collection-info"
	oldCollectionPrefix  = "root-coord/collection"
	partitionPrefix      = "root-coord/partitions"
	fieldPrefix          = "root-coord/fields"
	structPrefix         = "root-coord/struct-array-fields"
	functionPrefix       = "root-coord/functions"
	segmentPrefix        = "datacoord-meta/s"
	channelPrefix        = "datacoord-meta/channel-cp"
	collectionLoadPrefix = "querycoord-collection-loadinfo"
	partitionLoadPrefix  = "querycoord-partition-loadinfo"
	replicaPrefix        = "querycoord-replica"
	oldReplicaPrefix     = "queryCoord-ReplicaMeta"
	targetPrefix         = "queryCoord-Collection-Target"
	loadConfigPrefix     = "coord/load_info"
	pchannelPrefix       = "streamingcoord-meta/pchannel"
	broadcastPrefix      = "streamingcoord-meta/broadcast-task"
	walPrefix            = "streamingnode-meta/wal"
	sessionPrefix        = "session"
)

var catalog = map[string]proto.Message{
	dbPrefix:                          &etcdpb.DatabaseInfo{},
	collectionPrefix:                  &etcdpb.CollectionInfo{},
	oldCollectionPrefix:               &etcdpb.CollectionInfo{},
	partitionPrefix:                   &etcdpb.PartitionInfo{},
	fieldPrefix:                       &schemapb.FieldSchema{},
	structPrefix:                      &schemapb.StructArrayFieldSchema{},
	functionPrefix:                    &schemapb.FunctionSchema{},
	segmentPrefix:                     &datapb.SegmentInfo{},
	util.FieldIndexPrefix:             &indexpb.FieldIndex{},
	util.SegmentIndexPrefix:           &indexpb.SegmentIndex{},
	channelPrefix:                     &msgpb.MsgPosition{},
	"datacoord-meta/compaction-task":  &datapb.CompactionTask{},
	"datacoord-meta/import-job":       &datapb.ImportJob{},
	"datacoord-meta/copy-segment-job": &datapb.CopySegmentJob{},
	"datacoord-meta/external-collection-refresh-job": &datapb.ExternalCollectionRefreshJob{},
	"datacoord-meta/export-snapshot-job":             &datapb.ExportSnapshotJob{},
	"datacoord-meta/stats-task":                      &indexpb.StatsTask{},
	"datacoord-meta/analyze-task":                    &indexpb.AnalyzeTask{},
	"datacoord-meta/snapshot":                        &datapb.SnapshotInfo{},
	collectionLoadPrefix:                             &querypb.CollectionLoadInfo{},
	partitionLoadPrefix:                              &querypb.PartitionLoadInfo{},
	replicaPrefix:                                    &querypb.Replica{},
	oldReplicaPrefix:                                 &milvuspb.ReplicaInfo{},
	targetPrefix:                                     &querypb.CollectionTarget{},
	loadConfigPrefix:                                 &viewpb.CollectionLoadConfig{},
	pchannelPrefix:                                   &streamingpb.PChannelMeta{},
	broadcastPrefix:                                  &streamingpb.BroadcastTask{},
	walPrefix:                                        &streamingpb.WALCheckpoint{},
}

var legacyPrefixes = []string{collectionLoadPrefix, partitionLoadPrefix, replicaPrefix, oldReplicaPrefix, targetPrefix}

var gateNames = []string{
	"function.enableWriteBeforeMaterialization",
	"dataCoord.import.enableIDRangeMsg",
	"dataCoord.import.enableImportV3",
}

type collection struct {
	info                  *etcdpb.CollectionInfo
	partitions            []int64
	fields                []*schemapb.FieldSchema
	structs               []*schemapb.StructArrayFieldSchema
	functions             []*schemapb.FunctionSchema
	indexes               []*indexpb.IndexInfo
	load                  *querypb.CollectionLoadInfo
	partitionLoads        []*querypb.PartitionLoadInfo
	replicas, oldReplicas []*querypb.Replica
	configs               []*viewpb.CollectionLoadConfig
}

type clusterSnapshot struct {
	meta        string
	databases   map[int64]etcdpb.DatabaseState
	collections map[int64]*collection
	segments    map[int64]*datapb.SegmentInfo
	builds      map[int64][]*indexpb.SegmentIndex
	channelCP   map[string]*msgpb.MsgPosition
	wal         map[string]*streamingpb.WALCheckpoint
	pchannels   map[string]*streamingpb.PChannelMeta
	broadcasts  map[string]*streamingpb.BroadcastTask
	gates       map[string]string
	version     string
	// Retain original bytes only for records that can be modified.
	raw map[string]entry
}

func newSnapshot(meta string) *clusterSnapshot {
	return &clusterSnapshot{
		meta:        meta,
		databases:   make(map[int64]etcdpb.DatabaseState),
		collections: make(map[int64]*collection),
		segments:    make(map[int64]*datapb.SegmentInfo),
		builds:      make(map[int64][]*indexpb.SegmentIndex),
		channelCP:   make(map[string]*msgpb.MsgPosition),
		wal:         make(map[string]*streamingpb.WALCheckpoint),
		pchannels:   make(map[string]*streamingpb.PChannelMeta),
		broadcasts:  make(map[string]*streamingpb.BroadcastTask),
		gates:       make(map[string]string),
		raw:         make(map[string]entry),
	}
}

func (s *clusterSnapshot) getCollection(id int64) *collection {
	if s.collections[id] == nil {
		s.collections[id] = &collection{}
	}
	return s.collections[id]
}

func (s *clusterSnapshot) live(c *collection) bool {
	if c == nil || c.info == nil || c.info.GetState() != etcdpb.CollectionState_CollectionCreated {
		return false
	}
	state, exists := s.databases[c.info.GetDbId()]
	// Before database metadata was introduced, collections belonged to default.
	return state == etcdpb.DatabaseState_DatabaseCreated || (!exists && c.info.GetDbId() == util.DefaultDBID)
}

func (s *clusterSnapshot) assembleSchemas() {
	for _, c := range s.collections {
		if !s.live(c) {
			continue
		}
		schema := c.info.GetSchema()
		// RootCoord childMetadataStoredSeparately switches all child types
		// together. Never combine stale embedded lists with separate records.
		embedded := len(c.info.GetPartitionIDs())+len(c.info.GetPartitionNames())+len(c.info.GetPartitionCreatedTimestamps()) > 0 &&
			len(schema.GetFields())+len(schema.GetStructArrayFields()) > 0
		if embedded {
			c.partitions = c.info.GetPartitionIDs()
		} else if schema != nil {
			schema.Fields, schema.StructArrayFields, schema.Functions = c.fields, c.structs, c.functions
		}
		c.partitions = sortedIDs(c.partitions)
	}
}

func (db *store) load(ctx context.Context, plan *report) (*clusterSnapshot, error) {
	s := newSnapshot(db.meta)
	if err := db.scanSessions(ctx, plan, &s.version); err != nil {
		return nil, err
	}
	for _, prefix := range slices.Sorted(maps.Keys(catalog)) {
		base := db.meta + "/" + prefix + "/"
		plan.Summary[prefix] = 0
		err := db.scan(ctx, base, &plan.Revision, func(kv entry) {
			suffix := strings.TrimPrefix(kv.key, base)
			if prefix == walPrefix {
				pc, tail, ok := strings.Cut(suffix, "/")
				if !ok || tail != "consume-checkpoint" {
					return
				}
				suffix = pc
			}
			plan.Summary[prefix]++
			if err := s.decode(prefix, suffix, kv, plan); err != nil {
				plan.block("invalid_metadata", kv.key, err.Error(), "Repair the record in 3.0 before retrying.")
			}
		})
		if err != nil {
			return nil, err
		}
	}
	configBase := db.root + "/config/"
	err := db.scan(ctx, configBase, &plan.Revision, func(kv entry) {
		for _, name := range gateNames {
			if kv.key == configBase+config.FormatKey(name) {
				s.gates[name] = string(kv.value)
				plan.Summary["config"]++
			}
		}
	})
	s.assembleSchemas()
	return s, err
}

func (db *store) scanSessions(ctx context.Context, plan *report, version *string) error {
	base := db.meta + "/" + sessionPrefix + "/"
	return db.scan(ctx, base, &plan.Revision, func(kv entry) {
		plan.Summary[sessionPrefix]++
		switch strings.TrimPrefix(kv.key, base) {
		case "version":
			*version = string(kv.value)
		case "id", "cluster_id":
		default:
			plan.block("online_session", kv.key, "Milvus session still present", "Stop all Milvus nodes and wait for their leases to expire.")
		}
	})
}

func (s *clusterSnapshot) decode(prefix, suffix string, kv entry, plan *report) error {
	if strings.HasPrefix(prefix, "root-coord/") && bytes.Equal(kv.value, []byte{0xe2, 0x9b, 0xbc}) {
		return nil
	}
	raw := kv.value
	if prefix == targetPrefix && bytes.HasPrefix(raw, []byte{0x28, 0xb5, 0x2f, 0xfd}) {
		decoder, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(256<<20))
		if err != nil {
			return err
		}
		defer decoder.Close()
		raw, err = decoder.DecodeAll(raw, nil)
		if err != nil {
			return err
		}
	}
	msg := catalog[prefix].ProtoReflect().New().Interface()
	if err := proto.Unmarshal(raw, msg); err != nil {
		return merr.Wrap(err, "decode catalog value")
	}
	if prefix == segmentPrefix || prefix == loadConfigPrefix || slices.Contains(legacyPrefixes, prefix) {
		s.raw[kv.key] = kv
	}
	if strings.HasPrefix(prefix, "root-coord/") {
		return s.addRoot(prefix, suffix, msg)
	}
	switch v := msg.(type) {
	case *datapb.SegmentInfo:
		if s.segments[v.GetID()] != nil {
			return merr.WrapErrDataIntegrityMsg("duplicate segment ID %d", v.GetID())
		}
		s.segments[v.GetID()] = v
		return matchIDs(suffix, v.GetCollectionID(), v.GetPartitionID(), v.GetID())
	case *indexpb.FieldIndex:
		info := v.GetIndexInfo()
		if !v.GetDeleted() && info != nil {
			c := s.getCollection(info.GetCollectionID())
			c.indexes = append(c.indexes, info)
		}
		return matchIDs(suffix, info.GetCollectionID(), info.GetIndexID())
	case *indexpb.SegmentIndex:
		if !v.GetDeleted() {
			s.builds[v.GetSegmentID()] = append(s.builds[v.GetSegmentID()], v)
			plan.checkTask(kv.key, v)
		}
		return matchIDs(suffix, v.GetCollectionID(), v.GetPartitionID(), v.GetSegmentID(), v.GetBuildID())
	case *msgpb.MsgPosition:
		s.channelCP[suffix] = v
	case *streamingpb.PChannelMeta:
		s.pchannels[suffix] = v
	case *streamingpb.WALCheckpoint:
		s.wal[suffix] = v
	case *streamingpb.BroadcastTask:
		s.broadcasts[kv.key] = v
	case *querypb.CollectionLoadInfo:
		s.getCollection(v.GetCollectionID()).load = v
		return matchIDs(suffix, v.GetCollectionID())
	case *querypb.PartitionLoadInfo:
		c := s.getCollection(v.GetCollectionID())
		c.partitionLoads = append(c.partitionLoads, v)
		return matchIDs(suffix, v.GetCollectionID(), v.GetPartitionID())
	case *querypb.Replica:
		c := s.getCollection(v.GetCollectionID())
		c.replicas = append(c.replicas, v)
		return matchIDs(suffix, v.GetCollectionID(), v.GetID())
	case *milvuspb.ReplicaInfo:
		c := s.getCollection(v.GetCollectionID())
		c.oldReplicas = append(c.oldReplicas, &querypb.Replica{ID: v.GetReplicaID(), CollectionID: v.GetCollectionID()})
		return matchIDs(suffix, v.GetReplicaID())
	case *querypb.CollectionTarget:
		return matchIDs(suffix, v.GetCollectionID())
	case *viewpb.CollectionLoadConfig:
		c := s.getCollection(v.GetCollectionID())
		c.configs = append(c.configs, v)
		return matchIDs(suffix, v.GetCollectionID(), int64(v.GetVersion()))
	default:
		// Keep only the findings for jobs, which are never migrated.
		plan.checkTask(kv.key, msg)
	}
	return nil
}

func (s *clusterSnapshot) addRoot(prefix, suffix string, msg proto.Message) error {
	head, tail, _ := strings.Cut(suffix, "/")
	id, err := strconv.ParseInt(head, 10, 64)
	if err != nil {
		return err
	}
	switch v := msg.(type) {
	case *etcdpb.DatabaseInfo:
		s.databases[id] = v.GetState()
		return matchIDs(suffix, v.GetId())
	case *etcdpb.CollectionInfo:
		if prefix == collectionPrefix {
			if v.GetDbId() != 0 && v.GetDbId() != id {
				return merr.WrapErrDataIntegrityMsg("database ID mismatch, got %d", v.GetDbId())
			}
			v.DbId, suffix = id, tail
		}
		if v.GetDbId() == 0 {
			v.DbId = util.DefaultDBID
		}
		c := s.getCollection(v.GetID())
		if c.info != nil && !proto.Equal(c.info, v) {
			return merr.WrapErrDataIntegrityMsg("inconsistent collection records for ID %d", v.GetID())
		}
		c.info = v
		return matchIDs(suffix, v.GetID())
	case *etcdpb.PartitionInfo:
		if v.GetCollectionId() != 0 && v.GetCollectionId() != id {
			return merr.WrapErrDataIntegrityMsg("partition %d belongs to collection %d, expected %d", v.GetPartitionID(), v.GetCollectionId(), id)
		}
		if v.GetState() == etcdpb.PartitionState_PartitionCreated {
			c := s.getCollection(id)
			c.partitions = append(c.partitions, v.GetPartitionID())
		}
		return matchIDs(tail, v.GetPartitionID())
	case *schemapb.FieldSchema:
		c := s.getCollection(id)
		c.fields = append(c.fields, v)
		return matchIDs(tail, v.GetFieldID())
	case *schemapb.StructArrayFieldSchema:
		c := s.getCollection(id)
		c.structs = append(c.structs, v)
		return matchIDs(tail, v.GetFieldID())
	case *schemapb.FunctionSchema:
		c := s.getCollection(id)
		c.functions = append(c.functions, v)
		return matchIDs(tail, v.GetId())
	}
	return nil
}

func idPath(ids ...int64) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.FormatInt(id, 10)
	}
	return path.Join(parts...)
}

func matchIDs(suffix string, ids ...int64) error {
	if want := idPath(ids...); suffix != want {
		return merr.WrapErrDataIntegrityMsg("key ID %q does not match metadata %q", suffix, want)
	}
	return nil
}

func (s *clusterSnapshot) key(prefix string, ids ...int64) string {
	return fmt.Sprintf("%s/%s/%s", s.meta, prefix, idPath(ids...))
}
