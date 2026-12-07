package contamination_test

import (
	"reflect"
	"testing"

	"drillvector/internal/contamination"
	"drillvector/internal/model"
	"drillvector/internal/planner"
	"drillvector/internal/topology"
)

// TestDVContaminationChainReportsOnlyRealOverlapWindows verifies the
// per-unit decision layer reports exactly the simultaneous cells of a
// transitive A-B-C chain (A∩B and B∩C), never the chain span, and that
// ValidateDisjoint rejects a control unit touching any real overlap.
func TestDVContaminationChainReportsOnlyRealOverlapWindows(t *testing.T) {
	g, err := topology.New(
		[]model.Service{
			{ID: "svc", Zone: "z", Class: "api", Capacity: 10},
			{ID: "db", Zone: "z", Class: "database", Capacity: 10},
		},
		[]model.Dependency{{From: "svc", To: "db", Weight: .1, SampleSize: 1, ObservedAt: 1}},
		1,
	)
	if err != nil {
		t.Fatal(err)
	}
	units := make([]planner.Unit, 0, 8)
	for i := 0; i < 8; i++ {
		units = append(units, planner.Unit{ID: "u" + string(rune('a'+i)), ServiceID: "svc", Zone: "z", Class: "c"})
	}
	order := []string{"A", "B", "C"}
	windows := map[string][2]int64{"A": {100, 200}, "B": {150, 300}, "C": {240, 400}}
	ps := make([]model.Perturbation, 0, 3)
	for _, id := range order {
		w := windows[id]
		ps = append(ps, model.Perturbation{ID: id, ServiceID: "svc", Kind: model.Latency, Magnitude: 5, Start: w[0], End: w[1]})
	}
	plan, err := planner.Build(planner.Draft{
		ID: "chain-contam", TopologyRevision: g.Revision(), Seed: 9,
		Start: 0, End: 500, Metric: "latency_ms", Units: units,
		TreatmentFraction: .5, Perturbations: ps,
	}, g, 2)
	if err != nil {
		t.Fatal(err)
	}

	tracker := &contamination.Tracker{Graph: g}
	exposures, err := tracker.Derive(plan, model.EvidenceSnapshot{})
	if err != nil {
		t.Fatal(err)
	}
	if len(exposures) != len(plan.Assignments)*len(plan.Perturbations) {
		t.Fatalf("exposures=%d want %d", len(exposures), len(plan.Assignments)*len(plan.Perturbations))
	}

	decisions := contamination.Evaluate(exposures, contamination.Policy{RejectAnyOverlap: true})
	wantWindows := []model.Window{{Start: 150, End: 200}, {Start: 240, End: 300}}
	var controlChecked bool
	for _, a := range plan.Assignments {
		d := decisions[a.UnitID]
		if d.Usable {
			t.Fatalf("unit %s decision usable for chain overlap: %#v", a.UnitID, d)
		}
		if d.Reason == "" {
			t.Fatalf("unit %s missing rejection reason", a.UnitID)
		}
		if !reflect.DeepEqual(d.Overlaps, wantWindows) {
			t.Fatalf("unit %s overlaps=%#v want %#v", a.UnitID, d.Overlaps, wantWindows)
		}
		if !reflect.DeepEqual(d.Perturbations, []string{"A", "B", "C"}) {
			t.Fatalf("unit %s perturbations=%v", a.UnitID, d.Perturbations)
		}
		if a.Cohort == model.Control {
			controlChecked = true
		}
	}
	if !controlChecked {
		t.Fatal("fixture has no control units")
	}
	if err := contamination.ValidateDisjoint(decisions, plan.Assignments); err == nil {
		t.Fatal("ValidateDisjoint expected contamination error for control units")
	}

	summary := contamination.Summarize(decisions)
	if summary["excluded"] != len(plan.Assignments) || summary["overlap_windows"] != len(plan.Assignments)*2 {
		t.Fatalf("summary=%#v", summary)
	}
}

// TestDVContaminationTouchingBoundariesAreClean ensures half-open endpoint
// contact produces no overlap decisions.
func TestDVContaminationTouchingBoundariesAreClean(t *testing.T) {
	g, err := topology.New(
		[]model.Service{
			{ID: "svc", Zone: "z", Class: "api", Capacity: 10},
			{ID: "db", Zone: "z", Class: "database", Capacity: 10},
		},
		nil,
		1,
	)
	if err != nil {
		t.Fatal(err)
	}
	units := []planner.Unit{{ID: "u1", ServiceID: "svc", Zone: "z", Class: "c"}, {ID: "u2", ServiceID: "svc", Zone: "z", Class: "c"}, {ID: "u3", ServiceID: "svc", Zone: "z", Class: "c"}, {ID: "u4", ServiceID: "svc", Zone: "z", Class: "c"}}
	plan, err := planner.Build(planner.Draft{
		ID: "touch-contam", TopologyRevision: g.Revision(), Seed: 3,
		Start: 0, End: 300, Metric: "latency_ms", Units: units,
		TreatmentFraction: .5,
		Perturbations: []model.Perturbation{
			{ID: "T1", ServiceID: "svc", Kind: model.Latency, Magnitude: 1, Start: 100, End: 200},
			{ID: "T2", ServiceID: "svc", Kind: model.Latency, Magnitude: 1, Start: 200, End: 300},
		},
	}, g, 2)
	if err != nil {
		t.Fatal(err)
	}
	exposures, err := (&contamination.Tracker{Graph: g}).Derive(plan, model.EvidenceSnapshot{})
	if err != nil {
		t.Fatal(err)
	}
	decisions := contamination.Evaluate(exposures, contamination.Policy{RejectAnyOverlap: true})
	for unit, d := range decisions {
		if len(d.Overlaps) != 0 {
			t.Fatalf("unit %s has overlap windows at touching boundary: %#v", unit, d.Overlaps)
		}
		if !d.Usable {
			t.Fatalf("unit %s rejected despite touching-only windows: %s", unit, d.Reason)
		}
	}
	if err := contamination.ValidateDisjoint(decisions, plan.Assignments); err != nil {
		t.Fatalf("touching boundaries must be disjoint: %v", err)
	}
}
