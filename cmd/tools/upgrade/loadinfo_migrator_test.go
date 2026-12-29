package main

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func loadedCollection() *collection {
	return &collection{
		info: &etcdpb.CollectionInfo{
			ID: 10, DbId: 8, Schema: &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 1},
					{FieldID: 102, Name: "$meta", IsDynamic: true, DataType: schemapb.DataType_JSON},
					{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				},
				StructArrayFields: []*schemapb.StructArrayFieldSchema{
					{FieldID: 103, Name: "nested", Fields: []*schemapb.FieldSchema{{FieldID: 105}, {FieldID: 104}}},
				},
			},
		},
		partitions: []int64{20, 21},
		indexes: []*indexpb.IndexInfo{
			{CollectionID: 10, FieldID: 102, IndexID: 9},
			{CollectionID: 10, FieldID: 102, IndexID: 5, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "true"}}},
			{CollectionID: 10, FieldID: 102, IndexID: 6, IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}}},
			{CollectionID: 10, FieldID: 102, IndexID: 5},
			{CollectionID: 10, FieldID: 104, IndexID: 12},
			{CollectionID: 10, FieldID: 1, IndexID: 13},
		},
		load: &querypb.CollectionLoadInfo{
			CollectionID: 10, Status: querypb.LoadStatus_Loaded, LoadType: querypb.LoadType_LoadCollection,
			ReplicaNumber: 2, UserSpecifiedReplicaMode: true,
		},
		replicas: []*querypb.Replica{{ID: 55, CollectionID: 10}, {ID: 51, CollectionID: 10, ResourceGroup: "gpu"}},
	}
}

func baseSnapshot() *clusterSnapshot {
	s := newSnapshot(testMeta)
	s.databases[8] = etcdpb.DatabaseState_DatabaseCreated
	s.collections[10] = loadedCollection()
	return s
}

func planFor(t *testing.T, s *clusterSnapshot) *report {
	t.Helper()
	r := newReport("check", testMeta, false)
	r.plan(t.Context(), s, false)
	return r
}

func hasFinding(r *report, code string) bool {
	return slices.ContainsFunc(r.Findings, func(f finding) bool { return f.Code == code })
}

func plannedLoad(t *testing.T, r *report) *viewpb.CollectionLoadConfig {
	t.Helper()
	require.Zero(t, r.Blockers, "%v", r.Findings)
	require.NotEmpty(t, r.Changes)
	require.Equal(t, testMeta+"/coord/load_info/10/1", r.Changes[0].Key)
	require.Equal(t, putAction, r.Changes[0].Action)
	load := &viewpb.CollectionLoadConfig{}
	require.NoError(t, proto.Unmarshal(r.Changes[0].value, load))
	return load
}

func TestLoadConfig(t *testing.T) {
	s := baseSnapshot()
	c := s.collections[10]
	want := &viewpb.CollectionLoadConfig{
		CollectionID: 10, DbID: 8, Version: 1, PartitionIds: []int64{20, 21},
		RequiredFields: []*viewpb.LoadFieldConfig{
			{FieldId: 100}, {FieldId: 102, IndexIds: []int64{5, 9}}, {FieldId: 104, IndexIds: []int64{12}}, {FieldId: 105},
		},
		Replicas: []*viewpb.LoadReplicaConfig{
			{ReplicaId: 51, ResourceGroupName: "gpu", Priority: commonpb.LoadPriority_HIGH},
			{ReplicaId: 55, ResourceGroupName: "__default_resource_group", Priority: commonpb.LoadPriority_HIGH},
		},
		UserSpecifiedReplicaMode: true,
	}
	want.PreloadFields = want.RequiredFields
	got := plannedLoad(t, planFor(t, s))
	require.True(t, proto.Equal(want, got), "expected %v got %v", want, got)

	c.load.LoadFields = []int64{104, 102, 1, 102, 8888}
	c.load.LoadType = querypb.LoadType_LoadPartition
	c.partitionLoads = []*querypb.PartitionLoadInfo{
		{CollectionID: 10, PartitionID: 21, Status: querypb.LoadStatus_Loaded},
		{CollectionID: 10, PartitionID: 20, Status: querypb.LoadStatus_Loading},
		{CollectionID: 10, PartitionID: 22, Status: querypb.LoadStatus_Loaded},
	}
	c.oldReplicas = []*querypb.Replica{{ID: 51}, {ID: 56}}
	want.PartitionIds = []int64{21}
	want.PreloadFields = want.RequiredFields[1:3]
	want.Replicas = append(want.Replicas, &viewpb.LoadReplicaConfig{ReplicaId: 56, ResourceGroupName: common.DefaultResourceGroupName, Priority: commonpb.LoadPriority_HIGH})
	r := planFor(t, s)
	require.True(t, hasFinding(r, "orphan_partition"))
	got = plannedLoad(t, r)
	require.True(t, proto.Equal(want, got), "expected %v got %v", want, got)
	c.replicas = nil
	c.load.LoadFields = []int64{999}
	got = plannedLoad(t, planFor(t, s))
	require.Empty(t, got.PreloadFields)
	require.Len(t, got.Replicas, 2)
	require.Equal(t, common.DefaultResourceGroupName, got.Replicas[0].ResourceGroupName)
}

func TestLoadSkippedAndInvalid(t *testing.T) {
	for _, tc := range []struct {
		name    string
		edit    func(*clusterSnapshot, *collection)
		code    string
		blocked bool
	}{
		{"no database", func(s *clusterSnapshot, _ *collection) { delete(s.databases, 8) }, "orphan_load", false},
		{"no collection", func(_ *clusterSnapshot, c *collection) { c.info = nil }, "orphan_load", false},
		{"dropped", func(_ *clusterSnapshot, c *collection) { c.info.State = etcdpb.CollectionState_CollectionDropped }, "orphan_load", false},
		{"not loaded", func(_ *clusterSnapshot, c *collection) { c.load.Status = querypb.LoadStatus_Loading }, "orphan_load", false},
		{"zero replicas", func(_ *clusterSnapshot, c *collection) { c.load.ReplicaNumber = 0 }, "orphan_load", false},
		{"missing load", func(_ *clusterSnapshot, c *collection) { c.load = nil }, "orphan_load", false},
		{"missing partitions", func(_ *clusterSnapshot, c *collection) { c.load.LoadType = querypb.LoadType_LoadPartition }, "orphan_load", false},
		{"all rows stale", func(_ *clusterSnapshot, c *collection) {
			c.partitionLoads = []*querypb.PartitionLoadInfo{{PartitionID: 22, Status: querypb.LoadStatus_Loaded}}
		}, "orphan_load", false},
		{"missing replicas", func(_ *clusterSnapshot, c *collection) { c.replicas = nil }, "missing_replica", true},
		{"missing schema", func(_ *clusterSnapshot, c *collection) { c.info.Schema = nil }, "invalid_schema", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := baseSnapshot()
			tc.edit(s, s.collections[10])
			r := planFor(t, s)
			require.True(t, hasFinding(r, tc.code))
			require.Equal(t, tc.blocked, r.Blockers != 0)
			require.Empty(t, r.Changes)
		})
	}
}

func TestLoadIdempotenceAndConflict(t *testing.T) {
	s := baseSnapshot()
	c := s.collections[10]
	got := plannedLoad(t, planFor(t, s))
	slices.Reverse(got.PartitionIds)
	slices.Reverse(got.RequiredFields[1].IndexIds)
	slices.Reverse(got.RequiredFields)
	slices.Reverse(got.PreloadFields)
	slices.Reverse(got.Replicas)
	c.configs = []*viewpb.CollectionLoadConfig{got}
	r := planFor(t, s)
	require.Empty(t, r.Changes)
	require.Zero(t, r.Blockers)
	for _, edit := range []func(*viewpb.CollectionLoadConfig){
		func(v *viewpb.CollectionLoadConfig) { v.Version++ },
		func(v *viewpb.CollectionLoadConfig) { v.AutoLoad = true },
		func(v *viewpb.CollectionLoadConfig) { v.RequiredFields = nil },
		func(v *viewpb.CollectionLoadConfig) { v.PreloadFields[0].IndexIds = []int64{99} },
		func(v *viewpb.CollectionLoadConfig) { v.Replicas[0].ResourceGroupName = "other" },
		func(v *viewpb.CollectionLoadConfig) { v.PartitionIds = []int64{1} },
	} {
		c.configs[0] = proto.CloneOf(got)
		edit(c.configs[0])
		r = planFor(t, s)
		require.True(t, hasFinding(r, "load_conflict"))
		require.Empty(t, r.Changes)
	}
	c.configs = []*viewpb.CollectionLoadConfig{got, {Version: 2}}
	require.True(t, hasFinding(planFor(t, s), "load_conflict"))
	c.load = nil
	c.replicas = nil
	c.configs = c.configs[:1]
	require.Zero(t, planFor(t, s).Blockers)
	got.PartitionIds = []int64{999}
	require.True(t, hasFinding(planFor(t, s), "load_conflict"))
	got.PartitionIds = nil
	require.True(t, hasFinding(planFor(t, s), "load_conflict"))
}
