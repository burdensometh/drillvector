package planner

import (
	"sort"

	"drillvector/internal/intervals"
	"drillvector/internal/model"
)

// OverlapSegment is a half-open cell [Window.Start, Window.End) on which every
// perturbation listed in IDs is simultaneously active. Segments are the exact
// cells produced by partitioning the perturbation windows at every boundary,
// so a chained overlap A-B-C contributes only the real A∩B and B∩C segments —
// never the bounding span of the whole transitive component and never a
// boundary that merely touches.
type OverlapSegment struct {
	Window model.Window `json:"window"`
	IDs    []string     `json:"perturbation_ids"`
}

// OverlapGroup is a connected component of the perturbation overlap graph.
// Two perturbations are linked when their half-open windows share a
// positive-length segment; connectivity is transitive, so A overlaps B and B
// overlaps C places A, B and C in one group even though A and C never overlap.
// Segments holds the actual simultaneous cells inside the group.
type OverlapGroup struct {
	IDs      []string         `json:"ids"`
	Segments []OverlapSegment `json:"segments"`
}

// overlapsHalfOpen reports whether two half-open windows share a non-empty
// segment. Contact at a single endpoint — [0,5) and [5,10) — is not overlap.
func overlapsHalfOpen(a, b model.Window) bool {
	return a.Start < b.End && b.Start < a.End
}

func perturbationWindow(p model.Perturbation) model.Window {
	return model.Window{Start: p.Start, End: p.End}
}

// overlapComponents returns the connected components of the overlap graph as
// perturbation indices. Component membership is independent of slice order;
// callers canonicalize the output before exposing it.
func overlapComponents(ps []model.Perturbation) [][]int {
	n := len(ps)
	adj := make([][]int, n)
	for i := 0; i < n; i++ {
		wi := perturbationWindow(ps[i])
		for j := i + 1; j < n; j++ {
			if overlapsHalfOpen(wi, perturbationWindow(ps[j])) {
				adj[i] = append(adj[i], j)
				adj[j] = append(adj[j], i)
			}
		}
	}
	seen := make([]bool, n)
	var components [][]int
	for i := 0; i < n; i++ {
		if seen[i] {
			continue
		}
		component := make([]int, 0, 1)
		queue := []int{i}
		seen[i] = true
		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			component = append(component, cur)
			for _, next := range adj[cur] {
				if !seen[next] {
					seen[next] = true
					queue = append(queue, next)
				}
			}
		}
		components = append(components, component)
	}
	return components
}

// OverlapSegments returns every half-open segment where at least two
// perturbations are simultaneously active, in chronological order with
// sorted, deduplicated perturbation ids. The result is identical for every
// permutation of plan.Perturbations.
func OverlapSegments(p model.Plan) []OverlapSegment {
	tagged := make([]intervals.Tagged, 0, len(p.Perturbations))
	for _, q := range p.Perturbations {
		tagged = append(tagged, intervals.Tagged{
			Window: perturbationWindow(q),
			Tags:   []string{q.ID},
		})
	}
	parts, err := intervals.Partition(tagged)
	if err != nil {
		// Plans reaching the analyzer are validated; an invalid window simply
		// has no overlap cells. Group connectivity still works below.
		return nil
	}
	var out []OverlapSegment
	for _, part := range parts {
		if len(part.Tags) < 2 {
			continue
		}
		out = append(out, OverlapSegment{
			Window: part.Window,
			IDs:    append([]string(nil), part.Tags...),
		})
	}
	return out
}

// OverlapWindows returns the windows of OverlapSegments.
func OverlapWindows(p model.Plan) []model.Window {
	segments := OverlapSegments(p)
	out := make([]model.Window, 0, len(segments))
	for _, s := range segments {
		out = append(out, s.Window)
	}
	return out
}

// OverlapGroupDetails returns all transitive overlap components containing at
// least two perturbations together with the exact simultaneous segments that
// belong to each component. Groups and member ids are canonicalized, so the
// returned order does not depend on plan ordering.
func OverlapGroupDetails(p model.Plan) []OverlapGroup {
	components := overlapComponents(p.Perturbations)
	segments := OverlapSegments(p)
	var groups []OverlapGroup
	for _, component := range components {
		if len(component) < 2 {
			continue
		}
		idSet := make(map[string]bool, len(component))
		ids := make([]string, 0, len(component))
		for _, idx := range component {
			id := p.Perturbations[idx].ID
			if idSet[id] {
				continue
			}
			idSet[id] = true
			ids = append(ids, id)
		}
		sort.Strings(ids)
		group := OverlapGroup{IDs: ids}
		for _, seg := range segments {
			if segmentBelongsToGroup(seg.IDs, idSet) {
				group.Segments = append(group.Segments, OverlapSegment{
					Window: seg.Window,
					IDs:    append([]string(nil), seg.IDs...),
				})
			}
		}
		groups = append(groups, group)
	}
	sort.Slice(groups, func(i, j int) bool {
		return lessStringSlice(groups[i].IDs, groups[j].IDs)
	})
	return groups
}

func segmentBelongsToGroup(segmentIDs []string, groupIDs map[string]bool) bool {
	if len(segmentIDs) == 0 {
		return false
	}
	for _, id := range segmentIDs {
		if !groupIDs[id] {
			return false
		}
	}
	return true
}

func lessStringSlice(a, b []string) bool {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return len(a) < len(b)
}

// OverlapGroups returns the transitive overlap components containing at least
// two perturbations as sorted id lists. Connectivity follows overlap through
// intermediate perturbations (a chain A-B-C is one [A B C] group), endpoint
// contact is not an overlap, and the canonical ordering makes the result
// independent of the order of plan.Perturbations.
func OverlapGroups(p model.Plan) [][]string {
	details := OverlapGroupDetails(p)
	if len(details) == 0 {
		return nil
	}
	groups := make([][]string, 0, len(details))
	for _, g := range details {
		groups = append(groups, append([]string(nil), g.IDs...))
	}
	return groups
}
