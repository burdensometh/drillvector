package planner_test

import (
	"reflect"
	"sort"
	"testing"

	"drillvector/internal/model"
	"drillvector/internal/planner"
)

// dvChainWindows is the canonical three-perturbation chain:
//
//	A [100,200)
//	B [150,300)   -> A∩B = [150,200)
//	C [240,400)   -> B∩C = [240,300); A and C never meet
func dvChainPlan(order []string) model.Plan {
	windows := map[string][2]int64{
		"A": {100, 200},
		"B": {150, 300},
		"C": {240, 400},
	}
	svc := map[string]string{"A": "svc-a", "B": "svc-b", "C": "svc-c"}
	ps := make([]model.Perturbation, 0, len(order))
	for _, id := range order {
		w := windows[id]
		ps = append(ps, model.Perturbation{
			ID: id, ServiceID: svc[id], Kind: model.Latency, Magnitude: 1,
			Start: w[0], End: w[1],
		})
	}
	return model.Plan{ID: "chain", Revision: 1, Perturbations: ps}
}

func dvAllPermutations(ids []string) [][]string {
	var out [][]string
	var perm func(prefix []string, rest []string)
	perm = func(prefix []string, rest []string) {
		if len(rest) == 0 {
			out = append(out, append([]string(nil), prefix...))
			return
		}
		for i := range rest {
			next := append([]string(nil), rest[:i]...)
			next = append(next, rest[i+1:]...)
			perm(append(prefix, rest[i]), next)
		}
	}
	perm(nil, ids)
	return out
}

func TestDVOverlapGroupsChainIsTransitiveAndOrderIndependent(t *testing.T) {
	want := [][]string{{"A", "B", "C"}}
	for _, order := range dvAllPermutations([]string{"A", "B", "C"}) {
		got := planner.OverlapGroups(dvChainPlan(order))
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("order %v: groups=%#v want %#v", order, got, want)
		}
	}
}

func TestDVOverlapSegmentsAreExactSimultaneousCells(t *testing.T) {
	wantSegments := []planner.OverlapSegment{
		{Window: model.Window{Start: 150, End: 200}, IDs: []string{"A", "B"}},
		{Window: model.Window{Start: 240, End: 300}, IDs: []string{"B", "C"}},
	}
	for _, order := range dvAllPermutations([]string{"A", "B", "C"}) {
		got := planner.OverlapSegments(dvChainPlan(order))
		if !reflect.DeepEqual(got, wantSegments) {
			t.Fatalf("order %v: segments=%#v want %#v", order, got, wantSegments)
		}
		windows := planner.OverlapWindows(dvChainPlan(order))
		wantWindows := []model.Window{{Start: 150, End: 200}, {Start: 240, End: 300}}
		if !reflect.DeepEqual(windows, wantWindows) {
			t.Fatalf("order %v: windows=%#v want %#v", order, windows, wantWindows)
		}
		details := planner.OverlapGroupDetails(dvChainPlan(order))
		if len(details) != 1 {
			t.Fatalf("order %v: details=%#v", order, details)
		}
		g := details[0]
		if !reflect.DeepEqual(g.IDs, []string{"A", "B", "C"}) {
			t.Fatalf("order %v: group ids=%v", order, g.IDs)
		}
		if len(g.Segments) != 2 || g.Segments[0].Window != wantWindows[0] || g.Segments[1].Window != wantWindows[1] {
			t.Fatalf("order %v: group segments=%#v", order, g.Segments)
		}
	}
}

func TestDVOverlapBoundaryTouchIsNotOverlap(t *testing.T) {
	// [100,200) and [200,300) meet only at the half-open boundary 200.
	p := model.Plan{Perturbations: []model.Perturbation{
		{ID: "T1", ServiceID: "svc", Kind: model.Latency, Start: 100, End: 200},
		{ID: "T2", ServiceID: "svc", Kind: model.Latency, Start: 200, End: 300},
	}}
	if got := planner.OverlapGroups(p); len(got) != 0 {
		t.Fatalf("touching windows grouped: %#v", got)
	}
	if got := planner.OverlapSegments(p); len(got) != 0 {
		t.Fatalf("touching windows produced segments: %#v", got)
	}
	if got := planner.OverlapWindows(p); len(got) != 0 {
		t.Fatalf("touching windows produced windows: %#v", got)
	}
}

func TestDVOverlapGroupsSeparateComponentsStaySeparate(t *testing.T) {
	// Early chain A-B and late chain D-E, with a gap between B and D.
	p := model.Plan{Perturbations: []model.Perturbation{
		{ID: "A", ServiceID: "s1", Kind: model.Latency, Start: 0, End: 10},
		{ID: "B", ServiceID: "s1", Kind: model.Latency, Start: 5, End: 15},
		{ID: "D", ServiceID: "s2", Kind: model.Latency, Start: 100, End: 110},
		{ID: "E", ServiceID: "s2", Kind: model.Latency, Start: 105, End: 115},
	}}
	got := planner.OverlapGroups(p)
	want := [][]string{{"A", "B"}, {"D", "E"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("groups=%#v want %#v", got, want)
	}
	segments := planner.OverlapSegments(p)
	wantSeg := []planner.OverlapSegment{
		{Window: model.Window{Start: 5, End: 10}, IDs: []string{"A", "B"}},
		{Window: model.Window{Start: 105, End: 110}, IDs: []string{"D", "E"}},
	}
	if !reflect.DeepEqual(segments, wantSeg) {
		t.Fatalf("segments=%#v want %#v", segments, wantSeg)
	}
	details := planner.OverlapGroupDetails(p)
	if len(details) != 2 {
		t.Fatalf("details=%#v", details)
	}
	if details[0].IDs[0] > details[1].IDs[0] {
		t.Fatalf("groups not canonically ordered: %#v", details)
	}
}

func TestDVOverlapTripleCellTagsAllActive(t *testing.T) {
	p := model.Plan{Perturbations: []model.Perturbation{
		{ID: "A", ServiceID: "s", Kind: model.Latency, Start: 0, End: 20},
		{ID: "B", ServiceID: "s", Kind: model.Latency, Start: 5, End: 15},
		{ID: "C", ServiceID: "s", Kind: model.Latency, Start: 10, End: 12},
	}}
	segments := planner.OverlapSegments(p)
	gotWindows := make([]model.Window, 0, len(segments))
	for _, s := range segments {
		gotWindows = append(gotWindows, s.Window)
		if len(s.IDs) < 2 {
			t.Fatalf("segment with <2 tags: %#v", s)
		}
	}
	wantWindows := []model.Window{{Start: 5, End: 10}, {Start: 10, End: 12}, {Start: 12, End: 15}}
	if !reflect.DeepEqual(gotWindows, wantWindows) {
		t.Fatalf("windows=%#v want %#v", gotWindows, wantWindows)
	}
	triple := segments[1]
	if !reflect.DeepEqual(triple.IDs, []string{"A", "B", "C"}) {
		t.Fatalf("triple segment tags=%v", triple.IDs)
	}
	groups := planner.OverlapGroups(p)
	if !reflect.DeepEqual(groups, [][]string{{"A", "B", "C"}}) {
		t.Fatalf("groups=%#v", groups)
	}
}

func TestDVOverlapGroupsSinglePerturbationIsNotAGroup(t *testing.T) {
	p := model.Plan{Perturbations: []model.Perturbation{
		{ID: "solo", ServiceID: "svc", Kind: model.Latency, Start: 1, End: 2},
	}}
	if got := planner.OverlapGroups(p); got != nil {
		t.Fatalf("single perturbation produced groups: %#v", got)
	}
	if got := planner.OverlapSegments(p); got != nil {
		t.Fatalf("single perturbation produced segments: %#v", got)
	}
}

func TestDVOverlapSegmentsSortedAndDisjoint(t *testing.T) {
	p := dvChainPlan([]string{"C", "A", "B"})
	segments := planner.OverlapSegments(p)
	for i := 1; i < len(segments); i++ {
		if segments[i-1].Window.End > segments[i].Window.Start {
			t.Fatalf("segments overlap or unsorted: %#v", segments)
		}
	}
	ids := []string{}
	for _, g := range planner.OverlapGroups(p) {
		ids = append(ids, g...)
	}
	if !sort.StringsAreSorted(ids) {
		t.Fatalf("group ids not sorted: %v", ids)
	}
}
