package qviews

import (
	"math"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// FillSegmentRowCounts freezes physical row counts in the final placement order.
// A missing footprint in an older DataVersion is distinct from a known zero.
func FillSegmentRowCounts(view *viewpb.QueryViewOfShard, ref DataViewRef) {
	for _, node := range view.QueryNode {
		for _, part := range node.Partitions {
			rows := make([]int64, len(part.SegmentIds))
			for i, id := range part.SegmentIds {
				stat, ok := ref.Stats(id)
				if !ok || stat.RowNum < 0 {
					for _, n := range view.QueryNode {
						for _, p := range n.Partitions {
							p.SegmentRowCounts = nil
						}
					}
					return
				}
				rows[i] = stat.RowNum
			}
			part.SegmentRowCounts = rows
		}
	}
}

// SetSearchCoverage uses the complete shard as denominator and the final,
// post-pruning worker selections as numerators. An absent total requires full execution.
func SetSearchCoverage(plan *viewpb.QueryPlan, view *viewpb.QueryViewOfShard) {
	search := plan.GetLegacySearchRequest()
	if search == nil || search.GetIsAdvanced() != (len(search.GetSubReqs()) > 0) {
		return
	}
	legs := max(1, len(search.GetSubReqs()))
	// Reserve the total field, packed field headers and enclosing length growth.
	// Each signed row count takes at most ten bytes on the wire.
	const maxCoverageBytes = 64 << 10
	if len(plan.WorkNodes) == 0 || len(plan.WorkNodes) > (maxCoverageBytes-11)/(12+10*legs) {
		return
	}
	parts := make([]typeutil.Set[int64], legs)
	parts[0] = typeutil.NewSet(search.GetPartitionIDs()...)
	for i, sub := range search.GetSubReqs() {
		if sub == nil {
			return
		}
		parts[i] = typeutil.NewSet(sub.GetPartitionIDs()...)
	}
	workers := make(map[int64]*viewpb.QueryPlanWorkNode)
	for _, w := range plan.WorkNodes {
		if qn := w.GetQueryNode(); qn != nil {
			if len(w.SubSelections) > 0 && len(w.SubSelections) != legs {
				return
			}
			workers[qn.NodeId] = w
		}
	}
	// Reuse partition totals across unpruned hybrid legs. A partially selected
	// partition still requires the exact weights of its selected segments.
	partitionRows := make(map[*viewpb.QueryViewOfPartition]int64)
	var total int64
	for _, node := range view.QueryNode {
		for _, part := range node.Partitions {
			if len(part.SegmentRowCounts) != len(part.SegmentIds) {
				return
			}
			var sum int64
			for _, rows := range part.SegmentRowCounts {
				if rows < 0 || rows > math.MaxInt64-total {
					return
				}
				total += rows
				sum += rows
			}
			partitionRows[part] = sum
		}
	}
	if total == 0 {
		return
	}
	for _, node := range view.QueryNode {
		w := workers[node.NodeId]
		if w == nil {
			continue
		}
		w.SearchRows = make([]int64, legs)
		for i := range legs {
			w.SearchRows[i] = -1
			selection := w.SegmentSelection
			if len(w.SubSelections) > 0 {
				selection = w.SubSelections[i]
			}
			if selection.GetMode() == viewpb.SegmentSelection_None || (len(search.SubReqs) != 0 && search.SubReqs[i].GetSkip()) {
				continue
			}
			accept := SegmentSelector(selection)
			for _, part := range node.Partitions {
				if len(part.SegmentIds) == 0 || (parts[i].Len() > 0 && !parts[i].Contain(part.PartitionId)) {
					continue
				}
				if selection.GetMode() == viewpb.SegmentSelection_All {
					w.SearchRows[i] = max(0, w.SearchRows[i]) + partitionRows[part]
					continue
				}
				for j, id := range part.SegmentIds {
					if accept(id) {
						w.SearchRows[i] = max(0, w.SearchRows[i]) + part.SegmentRowCounts[j]
					}
				}
			}
		}
	}
	plan.TotalSealedRows = total
}
