package contamination

import (
	"testing"

	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/scenario"
	"drillvector/internal/scheduler"
)

// TestDeriveBatchExposure drives Tracker.Derive through the checkout
// scenario end to end, then re-derives every probability with an
// independent single-target Exposure call and requires exact agreement: the
// batch path must return the same values the per-target path would.
func TestDeriveBatchExposure(t *testing.T) {
	start := int64(1_800_000_000) * scenario.Second
	sc, err := scenario.BuildCheckout(start)
	if err != nil {
		t.Fatal(err)
	}
	store := observe.NewMemory()
	sim := scheduler.Simulator{Graph: sc.Graph, Plan: sc.Plan, Store: store, Config: scheduler.Config{Tick: scenario.Second, Ticks: 120, Seed: 99, Profiles: sc.Profiles, RetryFailures: true, MaxAttempts: 2}}
	if _, err := sim.Run(); err != nil {
		t.Fatal(err)
	}
	tracker := &Tracker{Graph: sc.Graph}
	got, err := tracker.Derive(sc.Plan, store.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) == 0 {
		t.Fatal("no exposures derived")
	}
	// Independent reference: solve each perturbation target separately.
	ref := map[string]map[string]float64{}
	for _, p := range sc.Plan.Perturbations {
		x, err := sc.Graph.Exposure(p.ServiceID, 1e-9, 500)
		if err != nil {
			t.Fatal(err)
		}
		ref[p.ServiceID] = x
	}
	for _, x := range got {
		var target string
		for _, p := range sc.Plan.Perturbations {
			if p.ID == x.PerturbationID {
				target = p.ServiceID
			}
		}
		if target == "" {
			t.Fatalf("exposure references unknown perturbation %s", x.PerturbationID)
		}
		want := ref[target][x.ServiceID]
		if x.Direct && want != 1 {
			t.Fatalf("direct perturbation %s exposure=%v want 1", x.PerturbationID, want)
		}
		if x.Probability != want {
			t.Fatalf("unit=%s service=%s perturbation=%s: batch %v want %v", x.UnitID, x.ServiceID, x.PerturbationID, x.Probability, want)
		}
	}
}

// TestDeriveRejectsStaleRevision ensures a plan pinned to another revision
// cannot pull exposure state from the cached engine.
func TestDeriveRejectsStaleRevision(t *testing.T) {
	start := int64(1_800_000_000) * scenario.Second
	sc, err := scenario.BuildCheckout(start)
	if err != nil {
		t.Fatal(err)
	}
	plan := sc.Plan
	plan.TopologyRevision = "stale-revision"
	tracker := &Tracker{Graph: sc.Graph}
	if _, err := tracker.Derive(plan, model.EvidenceSnapshot{}); err == nil {
		t.Fatal("expected revision mismatch error")
	}
}
