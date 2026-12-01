package queryclient

import (
	"context"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type searchOnNode func(context.Context, qviews.WorkNode, *viewpb.QueryPlan, qviews.ShardID) (*viewpb.SearchOnViewResponse, error)

// Only QN availability failures may remove an ANN result. Application errors
// and errors from another phase (including reduce and refill) remain fatal.
func queryNodeUnavailable(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	// The server can attach a Milvus business status alongside a view detail.
	var wire *viewerror.ViewClientStatus
	if errors.As(err, &wire) && wire.Unwrap() != nil {
		return false
	}
	var session *viewerror.NodeSessionUnavailable
	if errors.As(err, &session) {
		return true
	}
	ve := viewerror.AsViewError(err)
	if ve.ViewNotLoaded && (ve.IsViewNotFound() || ve.IsViewInvalidated()) {
		return true
	}
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.Unavailable {
		return false
	}
	// Client interceptors annotate even a bare transport failure with the RPC target.
	for _, detail := range st.Details() {
		if _, routing := detail.(*viewpb.RPCRequestContext); !routing {
			return false
		}
	}
	return true
}

func executePartialSearch(ctx context.Context, plan *viewpb.QueryPlan, shard qviews.ShardID, ratio float64, search searchOnNode, add func(qviews.ShardID, *viewpb.SearchOnViewResponse) error) error {
	nodes := workNodesFromPlan(plan)
	if len(nodes) != len(plan.WorkNodes) {
		return merr.WrapErrServiceInternalMsg("unsupported work node in partial search plan")
	}
	responses := make([]*viewpb.SearchOnViewResponse, len(nodes))
	missing := make([]error, len(nodes))
	group, gCtx := errgroup.WithContext(ctx)
	for i, node := range nodes {
		group.Go(func() error {
			resp, err := search(gCtx, node, plan, shard)
			if err != nil {
				failure := &workNodeFailure{node: node, shardID: shard, err: err}
				if node.NodeType() == qviews.NodeTypeQueryNode && queryNodeUnavailable(err) {
					missing[i] = failure
					return nil
				}
				return failure
			}
			if resp.GetLegacyResults() == nil {
				return merr.WrapErrServiceInternalMsg("missing search result from %s", node.String())
			}
			if err := merr.Error(resp.GetLegacyResults().GetStatus()); err != nil {
				return err
			}
			responses[i] = resp
			return nil
		})
	}
	err := group.Wait()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return err
	}
	retained, leastCoveredRows, err := coveredSearchWorkers(plan, missing, ratio)
	if err != nil {
		return err
	}
	for i, response := range responses {
		if missing[i] == nil {
			if err := add(shard, response); err != nil {
				return err
			}
		}
	}
	if len(retained) < len(nodes) {
		mlog.Info(ctx, "accepted partial Search on QueryView", mlog.FieldVChannel(shard.VChannel),
			mlog.Int64("replicaID", shard.ReplicaID), mlog.Any("viewVersion", plan.Version),
			mlog.Float64("requiredRatio", ratio), mlog.Int64("totalSealedRows", plan.TotalSealedRows),
			mlog.Int64("minCoveredRows", leastCoveredRows), mlog.Int("missingNodes", len(nodes)-len(retained)))
	}
	plan.WorkNodes = retained
	return nil
}

func coveredSearchWorkers(plan *viewpb.QueryPlan, missing []error, ratio float64) ([]*viewpb.QueryPlanWorkNode, int64, error) {
	var failure error
	for _, err := range missing {
		if err != nil {
			failure = err
			break
		}
	}
	if failure == nil {
		return plan.WorkNodes, plan.TotalSealedRows, nil
	}
	legs := max(1, len(plan.GetLegacySearchRequest().GetSubReqs()))
	covered := make([]int64, legs)
	affected := make([]bool, legs)
	retained := make([]*viewpb.QueryPlanWorkNode, 0, len(plan.WorkNodes))
	for i, worker := range plan.WorkNodes {
		if missing[i] == nil {
			retained = append(retained, worker)
		}
		if worker.GetQueryNode() == nil {
			continue
		}
		if len(worker.SearchRows) != legs {
			return nil, 0, failure
		}
		for leg, rows := range worker.SearchRows {
			if rows < -1 || rows > plan.TotalSealedRows-covered[leg] {
				return nil, 0, failure
			}
			if rows == -1 {
				continue
			}
			if missing[i] != nil {
				affected[leg] = true
			} else {
				covered[leg] += rows
			}
		}
	}
	leastCoveredRows := plan.TotalSealedRows
	for leg, lost := range affected {
		if lost {
			leastCoveredRows = min(leastCoveredRows, covered[leg])
		}
	}
	if float64(leastCoveredRows)/float64(plan.TotalSealedRows) < ratio {
		return nil, 0, failure
	}
	return retained, leastCoveredRows, nil
}
