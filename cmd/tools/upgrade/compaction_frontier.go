package main

import (
	"maps"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

type segmentSet map[int64]bool

// Keep this selection aligned with DataCoord's LoadableProjection and
// RetrieveSegment at bootstrap, before any segment has been admitted.
type compactionFrontier struct {
	segments map[int64]*datapb.SegmentInfo
	leaves   segmentSet
	ready    segmentSet
	usable   segmentSet
}

func (s *clusterSnapshot) fallbackSegments() map[int64]bool {
	f := compactionFrontier{
		segments: make(map[int64]*datapb.SegmentInfo),
		leaves:   segmentSet{}, ready: segmentSet{}, usable: segmentSet{},
	}
	for id, seg := range s.segments {
		if !s.live(s.collections[seg.GetCollectionID()]) ||
			seg.GetLevel() == datapb.SegmentLevel_L0 || seg.GetIsFake() || seg.GetIsImporting() ||
			(seg.GetIsInvisible() && seg.GetSealedAtDataVersion() == nil) ||
			(seg.GetState() != commonpb.SegmentState_Flushed && seg.GetState() != commonpb.SegmentState_Dropped) {
			continue
		}
		// StorageV2 binlogs can live in a separate catalog.
		if seg.GetManifestPath() == "" && len(seg.GetBinlogs()) == 0 && seg.GetStorageVersion() != 2 {
			continue
		}
		f.segments[id] = seg
		f.ready[id] = s.compactionReady(seg)
		if seg.GetState() == commonpb.SegmentState_Flushed {
			f.leaves[id] = true
		}
	}
	f.normalizeLeaves()
	expanded := segmentSet{}
	for id := range f.leaves {
		if !f.ready[id] && f.canUse(id) {
			expanded[id] = true
		}
	}
	return f.resolve(expanded)
}

// Outputs are published before their inputs are retired. If all inputs
// remain, keep them. Once any input is retired, keep the outputs instead.
func (f *compactionFrontier) normalizeLeaves() {
	remove := segmentSet{}
	for id := range f.leaves {
		parents := f.segments[id].GetCompactionFrom()
		if len(parents) == 0 {
			continue
		}
		present := 0
		for _, parent := range parents {
			if f.leaves[parent] {
				present++
			}
		}
		if present == len(parents) {
			remove[id] = true
		} else if present != 0 {
			for _, parent := range parents {
				remove[parent] = true
			}
		}
	}
	for id := range remove {
		delete(f.leaves, id)
	}
}

// A fallback is all-or-nothing. A missing, unrelated or cyclic branch
// cannot certify a complete set of readable ancestors.
func (f *compactionFrontier) canUse(id int64) bool {
	if ok, known := f.usable[id]; known {
		return ok
	}
	seg := f.segments[id]
	if seg == nil || (seg.GetState() == commonpb.SegmentState_Dropped && !seg.GetCompacted()) {
		return false
	}
	f.usable[id] = false
	f.usable[id] = f.ready[id] || f.parentsUsable(seg)
	return f.usable[id]
}

func (f *compactionFrontier) parentsUsable(seg *datapb.SegmentInfo) bool {
	for _, parent := range seg.GetCompactionFrom() {
		if f.segments[parent].GetCollectionID() != seg.GetCollectionID() || !f.canUse(parent) {
			return false
		}
	}
	return len(seg.GetCompactionFrom()) != 0
}

// Each candidate tracks the leaf expansions that selected it. This lets
// us cancel only the conflicting expansions when ancestors overlap.
func (f *compactionFrontier) candidates(expanded segmentSet) map[int64]segmentSet {
	out := make(map[int64]segmentSet, len(f.leaves))
	for root := range f.leaves {
		if !expanded[root] {
			if _, ok := out[root]; !ok {
				out[root] = nil
			}
			continue
		}
		visited := segmentSet{}
		var add func(int64)
		add = func(id int64) {
			if visited[id] {
				return
			}
			visited[id] = true
			if expanded[id] || !f.ready[id] {
				for _, parent := range f.segments[id].GetCompactionFrom() {
					add(parent)
				}
				return
			}
			if out[id] == nil {
				out[id] = segmentSet{}
			}
			out[id][root] = true
		}
		add(root)
	}
	return out
}

type ancestorCoverage struct {
	any, all bool
	owners   segmentSet
}

func (f *compactionFrontier) coverage(candidates map[int64]segmentSet) func(int64) ancestorCoverage {
	cache := make(map[int64]ancestorCoverage)
	var visit func(int64) ancestorCoverage
	visit = func(id int64) ancestorCoverage {
		if result, ok := cache[id]; ok {
			return result
		}
		cache[id] = ancestorCoverage{} // break cycles
		parents := f.segments[id].GetCompactionFrom()
		result := ancestorCoverage{all: len(parents) > 0}
		for _, parent := range parents {
			owners, found := candidates[parent]
			branch := ancestorCoverage{any: found, all: found, owners: owners}
			if !found {
				branch = visit(parent)
			}
			result.any = result.any || branch.any
			result.all = result.all && branch.all
			if len(branch.owners) > 0 {
				if result.owners == nil {
					result.owners = segmentSet{}
				}
				maps.Copy(result.owners, branch.owners)
			}
		}
		cache[id] = result
		return result
	}
	return visit
}

// M:N compactions can share only part of their input history. Expand
// overlapping outputs to a complete parent set, or cancel the responsible
// fallbacks when that set is unavailable. Canceled roots stay blocked.
func (f *compactionFrontier) resolve(expanded segmentSet) map[int64]bool {
	blocked := segmentSet{}
	for len(expanded) > 0 {
		candidates := f.candidates(expanded)
		coverage := f.coverage(candidates)
		expand, cancel, selected := segmentSet{}, segmentSet{}, segmentSet{}
		for id := range candidates {
			ancestors := coverage(id)
			seg := f.segments[id]
			switch {
			case ancestors.all:
				continue // already fully covered by other candidates
			case ancestors.any:
				if !blocked[id] && f.parentsUsable(seg) {
					expand[id] = true
				} else {
					maps.Copy(cancel, ancestors.owners)
				}
			case seg.GetState() == commonpb.SegmentState_Dropped:
				selected[id] = true
			}
		}
		if len(expand)+len(cancel) == 0 {
			return selected
		}
		maps.Copy(expanded, expand)
		for id := range cancel {
			delete(expanded, id)
			blocked[id] = true
		}
	}
	return nil
}
