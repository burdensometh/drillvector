package drillvector_test

import (
	"reflect"
	"testing"

	dv "drillvector"
)

// TestDVFacadePlanOverlapChain locks the exported root-package contract:
// transitive chain grouping, exact segments, half-open touching exclusion,
// and order independence through the stable drillvector facade.
func TestDVFacadePlanOverlapChain(t *testing.T) {
	mkPlan := func(order []string) dv.Plan {
		w := map[string][2]int64{"A": {100, 200}, "B": {150, 300}, "C": {240, 400}}
		p := dv.Plan{ID: "facade-chain", Revision: 1}
		for _, id := range order {
			o := w[id]
			p.Perturbations = append(p.Perturbations, dv.Perturbation{
				ID: id, ServiceID: "svc", Kind: dv.Latency, Magnitude: 1,
				Start: o[0], End: o[1],
			})
		}
		return p
	}
	orders := [][]string{{"A", "B", "C"}, {"C", "B", "A"}, {"B", "A", "C"}, {"A", "C", "B"}}
	for _, order := range orders {
		p := mkPlan(order)
		if got, want := dv.PlanOverlapGroups(p), [][]string{{"A", "B", "C"}}; !reflect.DeepEqual(got, want) {
			t.Fatalf("order %v: groups=%#v want %#v", order, got, want)
		}
		wantWindows := []dv.Window{{Start: 150, End: 200}, {Start: 240, End: 300}}
		if got := dv.PlanOverlapWindows(p); !reflect.DeepEqual(got, wantWindows) {
			t.Fatalf("order %v: windows=%#v want %#v", order, got, wantWindows)
		}
		segments := dv.PlanOverlapSegments(p)
		if len(segments) != 2 {
			t.Fatalf("order %v: segments=%#v", order, segments)
		}
		if !reflect.DeepEqual(segments[0].IDs, []string{"A", "B"}) ||
			!reflect.DeepEqual(segments[1].IDs, []string{"B", "C"}) {
			t.Fatalf("order %v: segment tags=%v / %v", order, segments[0].IDs, segments[1].IDs)
		}
		details := dv.PlanOverlapGroupDetails(p)
		if len(details) != 1 || !reflect.DeepEqual(details[0].IDs, []string{"A", "B", "C"}) {
			t.Fatalf("order %v: details=%#v", order, details)
		}
	}

	touch := dv.Plan{Perturbations: []dv.Perturbation{
		{ID: "T1", ServiceID: "svc", Kind: dv.Latency, Start: 100, End: 200},
		{ID: "T2", ServiceID: "svc", Kind: dv.Latency, Start: 200, End: 300},
	}}
	if got := dv.PlanOverlapGroups(touch); got != nil {
		t.Fatalf("touching boundary grouped via facade: %#v", got)
	}
	if got := dv.PlanOverlapWindows(touch); len(got) != 0 {
		t.Fatalf("touching boundary windows via facade: %#v", got)
	}
}

// TestDVFacadeAnalyzeChainControlExcluded drives the stable root-package
// analysis entry point (topology snapshot -> plan -> evidence -> attribution)
// with an A-B-C chain and a control observation inside the B∩C segment.
func TestDVFacadeAnalyzeChainControlExcluded(t *testing.T) {
	topo, err := dv.NewTopology(
		[]dv.Service{
			{ID: "svc", Zone: "z0", Class: "standard", Capacity: 10},
			{ID: "db", Zone: "z1", Class: "database", Capacity: 10},
		},
		[]dv.Dependency{{From: "svc", To: "db", Weight: .2}},
		1,
	)
	if err != nil {
		t.Fatal(err)
	}
	var units []dv.Unit
	for _, z := range []string{"z0", "z1"} {
		for n := 0; n < 4; n++ {
			units = append(units, dv.Unit{ID: "u-" + z + "-" + string(rune('a'+n)), ServiceID: "svc", Zone: z, Class: "standard"})
		}
	}
	base := int64(1_700_000_000_000_000_000)
	plan, err := dv.BuildPlan(dv.Draft{
		ID: "facade-chain-e2e", TopologyRevision: topo.Revision, Seed: 11,
		Start: base, End: base + 500, Metric: "latency_ms", Units: units, TreatmentFraction: .5,
		Perturbations: []dv.Perturbation{
			{ID: "A", ServiceID: "svc", Kind: dv.Latency, Magnitude: 10, Start: base + 100, End: base + 200},
			{ID: "B", ServiceID: "svc", Kind: dv.Latency, Magnitude: 10, Start: base + 150, End: base + 300},
			{ID: "C", ServiceID: "svc", Kind: dv.Latency, Magnitude: 10, Start: base + 240, End: base + 400},
		},
	}, topo, base-2)
	if err != nil {
		t.Fatal(err)
	}
	if groups := dv.PlanOverlapGroups(plan); len(groups) != 1 || len(groups[0]) != 3 {
		t.Fatalf("chain groups=%#v", groups)
	}

	var evs []dv.Evidence
	seq := uint64(0)
	add := func(unit string, at int64, value float64, pid, id string) {
		seq++
		evs = append(evs, dv.Evidence{
			ID: id, Source: "s", Sequence: seq, ObservedAt: at, EventTime: at,
			Kind: dv.RequestEvidence, ServiceID: "svc", UnitID: unit,
			LogicalRequest: id, Attempt: 1, Metric: "latency_ms", Value: value, Success: true,
			PerturbationID: pid,
		})
	}
	hit := ""
	for _, a := range plan.Assignments {
		add(a.UnitID, base+10, 10, "", "pre1-"+a.UnitID)
		add(a.UnitID, base+20, 11, "", "pre2-"+a.UnitID)
		add(a.UnitID, base+420, 20, "", "post1-"+a.UnitID)
		add(a.UnitID, base+430, 21, "", "post2-"+a.UnitID)
		if hit == "" && a.Stratum == "svc/z0/standard" && a.Cohort == dv.Control {
			hit = a.UnitID
		}
	}
	if hit == "" {
		t.Fatal("no z0 control unit in plan")
	}
	add(hit, base+270, 999, "C", "bc-hit")

	res, err := dv.Analyze(topo, plan, dv.EvidenceSnapshot{Generation: 1, Events: evs}, dv.AnalysisOptions{
		PreWindow:           dv.Window{Start: base, End: base + 100},
		PostWindow:          dv.Window{Start: base + 100, End: base + 500},
		Confidence:          .95,
		BootstrapIterations: 200,
		Seed:                5,
		ExcludeOverlap:      true,
		MinimumPerCohort:    1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Excluded["bc-hit"] != "unit was exposed to overlapping perturbations" {
		t.Fatalf("facade analyze did not exclude B-C control hit: %#v", res.Excluded)
	}
	for _, id := range []string{"pre1-" + hit, "pre2-" + hit, "post1-" + hit, "post2-" + hit, "bc-hit"} {
		if res.Excluded[id] != "unit was exposed to overlapping perturbations" {
			t.Fatalf("hit unit row %s missing overlap exclusion: %#v", id, res.Excluded)
		}
	}
}
