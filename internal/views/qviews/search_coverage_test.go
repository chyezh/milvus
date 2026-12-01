package qviews

import (
	"math"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestPartialSearchPlacementRows(t *testing.T) {
	part := &viewpb.QueryViewOfPartition{PartitionId: 1, SegmentIds: []int64{3, 2}}
	other := &viewpb.QueryViewOfPartition{PartitionId: 2, SegmentIds: []int64{4}}
	node := &viewpb.QueryViewOfQueryNode{NodeId: 5, Partitions: []*viewpb.QueryViewOfPartition{part, other}}
	view := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{}, QueryNode: []*viewpb.QueryViewOfQueryNode{node}, StreamingNode: &viewpb.QueryViewOfStreamingNode{}}
	rows := map[int64]int64{3: 0, 2: 90, 4: 10}
	patch := mockey.Mock((*stubDataViewRef).Stats).To(func(_ *stubDataViewRef, id int64) (SegmentStats, bool) {
		n, ok := rows[id]
		return SegmentStats{RowNum: n}, ok
	}).Build()
	defer patch.UnPatch()
	FillSegmentRowCounts(view, &stubDataViewRef{})
	require.Equal(t, []int64{0, 90}, part.SegmentRowCounts)
	require.Equal(t, []int64{10}, other.SegmentRowCounts)
	data, err := proto.Marshal(view)
	require.NoError(t, err)
	var recovered viewpb.QueryViewOfShard
	require.NoError(t, proto.Unmarshal(data, &recovered))
	b := NewQueryViewAtCoordBuilderFromView(&recovered)
	b.SetAssignments(map[int64]map[int64][]int64{6: {1: {2, 3}}})
	require.Equal(t, []int64{90, 0}, b.Build().QueryNode[0].Partitions[0].SegmentRowCounts)
	selected := FilterSelectedSegments(node, &viewpb.SegmentSelection{Mode: viewpb.SegmentSelection_Include, SegmentIds: []int64{2}})
	require.Equal(t, []int64{90}, selected.Partitions[0].SegmentRowCounts)
	delete(rows, 4)
	FillSegmentRowCounts(view, &stubDataViewRef{})
	require.Nil(t, part.SegmentRowCounts)
	require.Nil(t, other.SegmentRowCounts)
}

func TestPartialSearchPlanCoverage(t *testing.T) {
	part := &viewpb.QueryViewOfPartition{PartitionId: 1, SegmentIds: []int64{1, 2}, SegmentRowCounts: []int64{90, 5}}
	other := &viewpb.QueryViewOfPartition{PartitionId: 2, SegmentIds: []int64{3}, SegmentRowCounts: []int64{5}}
	view := &viewpb.QueryViewOfShard{QueryNode: []*viewpb.QueryViewOfQueryNode{
		{NodeId: 1, Partitions: []*viewpb.QueryViewOfPartition{part, other}},
		{NodeId: 2, Partitions: []*viewpb.QueryViewOfPartition{{PartitionId: 1, SegmentIds: []int64{5}, SegmentRowCounts: []int64{100}}}},
	}}
	req := &internalpb.SearchRequest{PartitionIDs: []int64{1}}
	worker := &viewpb.QueryPlanWorkNode{
		Node:             &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 1}},
		SegmentSelection: &viewpb.SegmentSelection{Mode: viewpb.SegmentSelection_Exclude, SegmentIds: []int64{2}},
	}
	plan := &viewpb.QueryPlan{Request: &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: req}, WorkNodes: []*viewpb.QueryPlanWorkNode{worker}}
	SetSearchCoverage(plan, view)
	require.EqualValues(t, 200, plan.TotalSealedRows)
	require.Equal(t, []int64{90}, worker.SearchRows)
	req.IsAdvanced = true
	req.SubReqs = []*internalpb.SubSearchRequest{{PartitionIDs: []int64{2}}, {PartitionIDs: []int64{1}}, {Skip: true}}
	worker.SubSelections = []*viewpb.SegmentSelection{{}, {Mode: viewpb.SegmentSelection_None}, {}}
	SetSearchCoverage(plan, view)
	require.Equal(t, []int64{5, -1, -1}, worker.SearchRows)
	for _, invalid := range [][]int64{nil, {0, -1}, {math.MaxInt64, 1}} {
		plan.TotalSealedRows = 0
		part.SegmentRowCounts = invalid
		SetSearchCoverage(plan, view)
		require.Zero(t, plan.TotalSealedRows)
	}
	part.SegmentRowCounts = []int64{0, 0}
	view.QueryNode = view.QueryNode[:1]
	other.SegmentRowCounts = []int64{0}
	SetSearchCoverage(plan, view)
	require.Zero(t, plan.TotalSealedRows)
	part.SegmentRowCounts = []int64{0, 1}
	worker.SubSelections = worker.SubSelections[:1]
	SetSearchCoverage(plan, view)
	require.Zero(t, plan.TotalSealedRows)
	plan.WorkNodes = nil
	SetSearchCoverage(plan, view)
	require.Zero(t, plan.TotalSealedRows)
}

func TestSegmentRowCountsWireSize(t *testing.T) {
	for _, segments := range []int{10_000, 100_000} {
		part := &viewpb.QueryViewOfPartition{SegmentIds: make([]int64, segments)}
		baseSize := proto.Size(part)
		part.SegmentRowCounts = make([]int64, segments)
		for i := range part.SegmentRowCounts {
			part.SegmentRowCounts[i] = 999_999
		}
		require.Equal(t, segments*3+4, proto.Size(part)-baseSize)
	}
}

func TestPartialSearchCoverageBudgetAndLegacyRequests(t *testing.T) {
	req := &internalpb.SearchRequest{IsAdvanced: true, SubReqs: []*internalpb.SubSearchRequest{{}}}
	worker := &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_QueryNode{QueryNode: &viewpb.QueryWorkNode{NodeId: 1}}}
	plan := &viewpb.QueryPlan{Request: &viewpb.QueryPlan_LegacySearchRequest{LegacySearchRequest: req}, WorkNodes: []*viewpb.QueryPlanWorkNode{worker}}
	view := &viewpb.QueryViewOfShard{QueryNode: []*viewpb.QueryViewOfQueryNode{{NodeId: 1, Partitions: []*viewpb.QueryViewOfPartition{
		{SegmentIds: []int64{1}, SegmentRowCounts: []int64{12}},
	}}}}
	req.SubReqs = make([]*internalpb.SubSearchRequest, 7000)
	SetSearchCoverage(plan, view)
	require.Zero(t, plan.TotalSealedRows)
	req.SubReqs = []*internalpb.SubSearchRequest{nil}
	SetSearchCoverage(plan, view)
	require.Zero(t, plan.TotalSealedRows)
	req.SubReqs = nil
	SetSearchCoverage(plan, view)
	require.Zero(t, plan.TotalSealedRows)
	req.IsAdvanced = false
	SetSearchCoverage(plan, view)
	require.EqualValues(t, 12, plan.TotalSealedRows)
	require.Equal(t, []int64{12}, worker.SearchRows)
}
