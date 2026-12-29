package main

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func sortedIDs(ids []int64) []int64 {
	slices.Sort(ids)
	return slices.Compact(ids)
}

func (r *report) planLoads(s *clusterSnapshot) {
	for _, id := range slices.Sorted(maps.Keys(s.collections)) {
		c := s.collections[id]
		config := r.loadConfig(s, id, c)
		key := s.key(loadConfigPrefix, id, 1)
		if len(c.configs) != 0 {
			if len(c.configs) == 1 {
				current := normalizeConfig(c.configs[0])
				if config != nil && proto.Equal(config, current) {
					continue
				}
				if c.load == nil && s.live(c) && matchesCleanedConfig(c, current) {
					continue
				}
			}
			r.block("load_conflict", s.key(loadConfigPrefix, id), "Existing load config or version conflicts with migration", "Inspect the catalog and original backup. Do not overwrite a master load version.")
			continue
		}
		if config == nil {
			continue
		}
		value, err := proto.Marshal(config)
		if err != nil {
			r.block("invalid_load", key, err.Error(), "Repair legacy metadata before migrating.")
			continue
		}
		r.Changes = append(r.Changes, mutation{
			Action: putAction, Key: key, value: value,
			Reason: fmt.Sprintf("version=1 partitions=%v required=%d preload=%d replicas=%d", config.PartitionIds, len(config.RequiredFields), len(config.PreloadFields), len(config.Replicas)),
		})
	}
}

func (r *report) loadConfig(s *clusterSnapshot, id int64, c *collection) *viewpb.CollectionLoadConfig {
	load := c.load
	if !s.live(c) || load.GetStatus() != querypb.LoadStatus_Loaded || load.GetReplicaNumber() <= 0 {
		if load != nil || len(c.partitionLoads)+len(c.replicas)+len(c.oldReplicas) > 0 {
			r.warn("orphan_load", idPath(id), fmt.Sprintf("Skipped legacy metadata (live=%t status=%s replica_number=%d partitions=%d replicas=%d)",
				s.live(c), load.GetStatus(), load.GetReplicaNumber(), len(c.partitionLoads), len(c.replicas)+len(c.oldReplicas)), "Review residual LoadInfo and replica rows.")
		}
		return nil
	}
	var partitions []int64
	for _, p := range c.partitionLoads {
		_, live := slices.BinarySearch(c.partitions, p.GetPartitionID())
		if live && p.GetStatus() == querypb.LoadStatus_Loaded {
			partitions = append(partitions, p.GetPartitionID())
		} else {
			r.warn("orphan_partition", s.key(partitionLoadPrefix, id, p.GetPartitionID()), "Skipped a dropped or not fully loaded partition", "Verify loaded partitions in 3.0.")
		}
	}
	if len(c.partitionLoads) == 0 && load.GetLoadType() == querypb.LoadType_LoadCollection {
		partitions = c.partitions
	}
	if len(partitions) == 0 {
		r.warn("orphan_load", idPath(id), "No live loaded partitions", "Verify the collection load state in 3.0.")
		return nil
	}
	replicas := replicaConfigs(c)
	if len(replicas) == 0 {
		r.block("missing_replica", idPath(id), "Loaded collection has no replicas", "Recover QueryCoord replica metadata in 3.0.")
		return nil
	}
	required := requiredFields(c)
	if len(required) == 0 {
		r.block("invalid_schema", idPath(id), "Loaded collection has no user fields", "Verify the RootCoord schema before migrating.")
		return nil
	}
	preload := required
	if len(load.GetLoadFields()) > 0 {
		preload = selectFields(required, load.GetLoadFields())
	}
	return &viewpb.CollectionLoadConfig{
		CollectionID: id, DbID: c.info.GetDbId(), Version: 1, PartitionIds: sortedIDs(partitions),
		RequiredFields: required, PreloadFields: preload, Replicas: replicas,
		UserSpecifiedReplicaMode: load.GetUserSpecifiedReplicaMode(), AutoLoad: false,
	}
}

func requiredFields(c *collection) []*viewpb.LoadFieldConfig {
	indexes := make(map[int64][]int64)
	for _, f := range typeutil.GetAllFieldSchemas(c.info.GetSchema()) {
		if f.GetFieldID() >= common.StartOfUserFieldID {
			indexes[f.GetFieldID()] = nil
		}
	}
	for _, idx := range c.indexes {
		id := idx.GetFieldID()
		visible, _ := common.IsIndexVisible(idx.GetIndexParams()...)
		if _, user := indexes[id]; user && visible {
			indexes[id] = append(indexes[id], idx.GetIndexID())
		}
	}
	fields := make([]*viewpb.LoadFieldConfig, 0, len(indexes))
	for _, id := range slices.Sorted(maps.Keys(indexes)) {
		fields = append(fields, &viewpb.LoadFieldConfig{FieldId: id, IndexIds: sortedIDs(indexes[id])})
	}
	return fields
}

func selectFields(fields []*viewpb.LoadFieldConfig, ids []int64) []*viewpb.LoadFieldConfig {
	wanted := make(map[int64]bool, len(ids))
	for _, id := range ids {
		wanted[id] = true
	}
	var selected []*viewpb.LoadFieldConfig
	for _, field := range fields {
		if wanted[field.GetFieldId()] {
			selected = append(selected, field)
		}
	}
	return selected
}

func replicaConfigs(c *collection) []*viewpb.LoadReplicaConfig {
	byID := make(map[int64]string)
	// 3.0 reads both layouts. A modern row carries the RG if both exist.
	for _, replica := range c.oldReplicas {
		byID[replica.GetID()] = common.DefaultResourceGroupName
	}
	for _, replica := range c.replicas {
		byID[replica.GetID()] = cmp.Or(replica.GetResourceGroup(), common.DefaultResourceGroupName)
	}
	var result []*viewpb.LoadReplicaConfig
	for _, id := range slices.Sorted(maps.Keys(byID)) {
		result = append(result, &viewpb.LoadReplicaConfig{ReplicaId: id, ResourceGroupName: byID[id], Priority: commonpb.LoadPriority_HIGH})
	}
	return result
}

func normalizeConfig(config *viewpb.CollectionLoadConfig) *viewpb.CollectionLoadConfig {
	out := proto.CloneOf(config)
	out.PartitionIds = sortedIDs(out.PartitionIds)
	for _, fields := range [][]*viewpb.LoadFieldConfig{out.RequiredFields, out.PreloadFields} {
		for _, field := range fields {
			field.IndexIds = sortedIDs(field.IndexIds)
		}
		slices.SortFunc(fields, func(a, b *viewpb.LoadFieldConfig) int { return cmp.Compare(a.FieldId, b.FieldId) })
	}
	slices.SortFunc(out.Replicas, func(a, b *viewpb.LoadReplicaConfig) int { return cmp.Compare(a.ReplicaId, b.ReplicaId) })
	return out
}

// After --cleanup-legacy, the exact loaded subset and RG assignments survive
// only in version 1. Validate all constraints that can still be reconstructed.
func matchesCleanedConfig(c *collection, current *viewpb.CollectionLoadConfig) bool {
	if len(current.GetPartitionIds()) == 0 || len(current.GetReplicas()) == 0 || len(current.GetRequiredFields()) == 0 {
		return false
	}
	for _, id := range current.GetPartitionIds() {
		if _, ok := slices.BinarySearch(c.partitions, id); !ok {
			return false
		}
	}
	var preload []int64
	for _, f := range current.GetPreloadFields() {
		preload = append(preload, f.GetFieldId())
	}
	var replicas []*querypb.Replica
	for _, rep := range current.GetReplicas() {
		replicas = append(replicas, &querypb.Replica{ID: rep.GetReplicaId(), ResourceGroup: rep.GetResourceGroupName()})
	}
	fields := requiredFields(c)
	want := &viewpb.CollectionLoadConfig{
		CollectionID: c.info.GetID(), DbID: c.info.GetDbId(), Version: 1,
		PartitionIds: current.PartitionIds, RequiredFields: fields, PreloadFields: selectFields(fields, preload),
		Replicas: replicaConfigs(&collection{replicas: replicas}), UserSpecifiedReplicaMode: current.UserSpecifiedReplicaMode,
	}
	return proto.Equal(current, want)
}
