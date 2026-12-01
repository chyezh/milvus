package queryclient

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPartialSearchOnView(t *testing.T) {
	setupTestReplicaRouting(t)
	shard := qviews.ShardID{ReplicaID: 1, VChannel: "by-dev-rootcoord-dml_0_100v0"}
	first, second := qviews.NewQueryNode(11), qviews.NewQueryNode(12)
	base := legacySearchPlan(shard, first)
	base.TotalSealedRows = 100
	base.WorkNodes = append(base.WorkNodes, legacySearchPlan(shard, second).WorkNodes[0])
	base.WorkNodes[0].SearchRows = []int64{90}
	base.WorkNodes[1].SearchRows = []int64{10}
	client := NewLegacyViewQueryClient(ViewQueryClientConfig{MaxRetries: 1}, &legacyPlanClient{}, &legacyServiceClient{}, &legacyResolver{vchannels: []string{shard.VChannel}})
	defer client.Close()
	attempts := 0
	get := mockey.Mock((*legacyPlanClient).GetQueryPlan).To(func(_ *legacyPlanClient, _ context.Context, _ qviews.ShardID, r *viewpb.GetQueryPlanRequest) (*viewpb.GetQueryPlanResponse, error) {
		attempts++
		p := proto.Clone(base).(*viewpb.QueryPlan)
		if !r.RequestSearchCoverage {
			p.TotalSealedRows = 0
		}
		return &viewpb.GetQueryPlanResponse{Plan: p}, nil
	}).Build()
	defer get.UnPatch()
	var offline bool
	search := mockey.Mock((*legacyServiceClient).SearchOnView).To(func(_ *legacyServiceClient, _ context.Context, node qviews.WorkNode, _ *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error) {
		if node == second && offline {
			return nil, status.Error(codes.Unavailable, "disconnected")
		}
		return &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Success()}}, nil
	}).Build()
	defer search.UnPatch()
	params := paramtable.Get()
	key := params.QueryNodeCfg.PartialResultRequiredDataRatio.Key
	old := params.QueryNodeCfg.PartialResultRequiredDataRatio.GetValue()
	defer params.Save(key, old)
	req := &LegacySearchRequest{Req: &internalpb.SearchRequest{CollectionID: 100}, AllowStreaming: true}
	offline = true
	params.Save(key, "0.9")
	got, err := client.Legacy().Search(t.Context(), req)
	require.NoError(t, err)
	require.True(t, got.Plans[0].Partial)
	require.Equal(t, []qviews.WorkNode{first}, got.Plans[0].WorkNodes)
	require.Len(t, got.Plans[0].Selections, 1)
	require.True(t, proto.Equal(base.Mvcc, got.Plans[0].Mvcc))
	require.True(t, proto.Equal(base.Version, got.Plans[0].Version))
	refill := mockey.Mock((*legacyServiceClient).QueryOnView).To(func(_ *legacyServiceClient, _ context.Context, node qviews.WorkNode, r *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error) {
		if node != first || !proto.Equal(base.Mvcc, r.Mvcc) {
			return nil, merr.WrapErrServiceInternalMsg("refill used the wrong snapshot or node")
		}
		return nil, merr.WrapErrServiceInternalMsg("refill failed")
	}).Build()
	defer refill.UnPatch()
	_, err = client.Legacy().Query(t.Context(), &LegacyQueryRequest{Req: &internalpb.RetrieveRequest{}, Plans: got.Plans})
	require.ErrorContains(t, err, "refill failed")
	require.Equal(t, 1, attempts)
	// A streaming-enabled caller can only see rows after the winning replica
	// has met the coverage threshold, including with adaptive routing enabled.
	adaptive := NewLegacyViewQueryClient(ViewQueryClientConfig{MaxRetries: 1, ReplicaSelection: func() ReplicaSelectionConfig {
		return ReplicaSelectionConfig{LatencyWeighted: true, HedgeEnabled: true}
	}}, &legacyPlanClient{}, &legacyServiceClient{}, &legacyResolver{vchannels: []string{shard.VChannel}})
	defer adaptive.Close()
	got, err = adaptive.Legacy().Search(t.Context(), req)
	require.NoError(t, err)
	require.Nil(t, got.Stream)
	require.Len(t, got.Results, 1)
	require.True(t, got.Plans[0].Partial)
	require.Equal(t, []qviews.WorkNode{first}, got.Plans[0].WorkNodes)

	req.AllowStreaming = false
	for _, ratio := range []string{"0.91", "1"} {
		params.Save(key, ratio)
		_, err := client.Legacy().Search(t.Context(), req)
		require.Error(t, err)
	}
	params.Save(key, "0")
	req.Req.IsIterator = true
	_, err = client.Legacy().Search(t.Context(), req)
	require.Error(t, err)
	req.Req.IsIterator = false
	offline = false
	got, err = client.Legacy().Search(t.Context(), req)
	require.NoError(t, err)
	require.False(t, got.Plans[0].Partial)
	require.Len(t, got.Plans[0].WorkNodes, 2)

	// An older SN ignores RequestSearchCoverage and returns no denominator.
	offline = true
	base.TotalSealedRows = 0
	_, err = client.Legacy().Search(t.Context(), req)
	require.Error(t, err)
}

func TestPartialSearchCoverageBoundaries(t *testing.T) {
	shard := qviews.ShardID{ReplicaID: 1, VChannel: "shard"}
	plan := legacySearchPlan(shard, qviews.NewQueryNode(1))
	plan.GetLegacySearchRequest().SubReqs = []*internalpb.SubSearchRequest{{}, {}}
	plan.TotalSealedRows = 100
	plan.WorkNodes = append(plan.WorkNodes, legacySearchPlan(shard, qviews.NewQueryNode(2)).WorkNodes[0],
		&viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "p"}}})
	plan.WorkNodes[0].SearchRows = []int64{90, 2}
	plan.WorkNodes[1].SearchRows = []int64{10, -1}
	lost := status.Error(codes.Unavailable, "no session")
	got, rows, err := coveredSearchWorkers(plan, []error{nil, lost, nil}, 0.9)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.EqualValues(t, 90, rows)
	plan.WorkNodes[1].SearchRows[1] = 1
	_, _, err = coveredSearchWorkers(plan, []error{nil, lost, nil}, 0.9)
	require.ErrorIs(t, err, lost)
	_, _, err = coveredSearchWorkers(plan, []error{lost, lost, nil}, 0.1)
	require.ErrorIs(t, err, lost)
	got, _, err = coveredSearchWorkers(plan, []error{lost, lost, nil}, 0)
	require.NoError(t, err)
	require.Len(t, got, 1)
	plan.WorkNodes[0].SearchRows = nil
	_, _, err = coveredSearchWorkers(plan, []error{lost, lost, nil}, 0)
	require.ErrorIs(t, err, lost)
	plan.WorkNodes[0].SearchRows = []int64{101, -1}
	_, _, err = coveredSearchWorkers(plan, []error{lost, lost, nil}, 0)
	require.ErrorIs(t, err, lost)
}

func TestPartialSearchFailureClassification(t *testing.T) {
	preparing := viewerror.NewViewInvalidated("preparing")
	preparing.ViewNotLoaded = true
	wire := viewerror.ConvertViewError("SearchOnView", viewerror.NewGRPCStatusFromViewError(preparing).Err())
	require.True(t, queryNodeUnavailable(wire))
	withBusiness, err := viewerror.NewGRPCStatusFromViewError(preparing).WithDetails(merr.Status(merr.ErrParameterInvalid))
	require.NoError(t, err)
	require.False(t, queryNodeUnavailable(viewerror.ConvertViewError("SearchOnView", withBusiness.Err())))
	require.True(t, queryNodeUnavailable(viewerror.AttachRPCContext(status.Error(codes.Unavailable, "connection refused"), &viewpb.RPCRequestContext{})))
	require.True(t, queryNodeUnavailable(&viewerror.NodeSessionUnavailable{Cause: status.Error(codes.Unavailable, "session missing")}))
	for _, err := range []error{viewerror.NewViewInvalidated("schema mismatch"), viewerror.NewViewNotFound("ambiguous old peer"), viewerror.NewOnShutdownError("client closing"), merr.ErrParameterInvalid, context.Canceled, context.DeadlineExceeded, status.Error(codes.DeadlineExceeded, "timeout"), viewerror.ConvertViewError("SearchOnView", viewerror.NewGRPCStatusFromError(merr.WrapErrServiceUnavailable("backend")).Err())} {
		require.False(t, queryNodeUnavailable(err), "%v", err)
	}
}

func TestPartialSearchRejectsFatalResults(t *testing.T) {
	shard := qviews.ShardID{ReplicaID: 1, VChannel: "shard"}
	base := legacySearchPlan(shard, qviews.NewQueryNode(1))
	base.WorkNodes = append(base.WorkNodes, &viewpb.QueryPlanWorkNode{Node: &viewpb.QueryPlanWorkNode_StreamingNode{StreamingNode: &viewpb.StreamingWorkNode{Pchannel: "p"}}})
	base.WorkNodes[0].SearchRows = []int64{99}
	base.TotalSealedRows = 99
	for _, tc := range []struct {
		name     string
		response *viewpb.SearchOnViewResponse
		err      error
	}{
		{"SN unavailable", nil, status.Error(codes.Unavailable, "sn lost")},
		{"missing response", nil, nil},
		{"business status", &viewpb.SearchOnViewResponse{LegacyResults: &internalpb.SearchResults{Status: merr.Status(merr.ErrParameterInvalid)}}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			collector := newLegacySearchCollector()
			err := executePartialSearch(t.Context(), base, shard, 0, func(_ context.Context, node qviews.WorkNode, _ *viewpb.QueryPlan, _ qviews.ShardID) (*viewpb.SearchOnViewResponse, error) {
				if node.NodeType() == qviews.NodeTypeQueryNode {
					return nil, status.Error(codes.Unavailable, "qn down")
				}
				return tc.response, tc.err
			}, collector.Add)
			require.Error(t, err)
			require.Empty(t, collector.results)
			require.Len(t, base.WorkNodes, 2)
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, executePartialSearch(ctx, base, shard, 0, func(ctx context.Context, _ qviews.WorkNode, _ *viewpb.QueryPlan, _ qviews.ShardID) (*viewpb.SearchOnViewResponse, error) {
		return nil, ctx.Err()
	}, newLegacySearchCollector().Add), context.Canceled)
}

func TestPartialSearchDeadlineDiscardsResponses(t *testing.T) {
	shard := qviews.ShardID{ReplicaID: 1, VChannel: "shard"}
	plan := legacySearchPlan(shard, qviews.NewQueryNode(1))
	plan.TotalSealedRows = 100
	plan.WorkNodes[0].SearchRows = []int64{100}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	collector := newLegacySearchCollector()
	err := executePartialSearch(ctx, plan, shard, 0, func(ctx context.Context, _ qviews.WorkNode, _ *viewpb.QueryPlan, _ qviews.ShardID) (*viewpb.SearchOnViewResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}, collector.Add)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, collector.results)
	require.Len(t, plan.WorkNodes, 1)
}
