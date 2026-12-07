package drillvector_test

import (
	"testing"

	dv "drillvector"
)

// TestRootWaveContract exercises the exported drillvector wave surface with a
// minimal aborted rollout: the abort must preserve the executed subset and
// the abort-missed unit must remain a control.
func TestRootWaveContract(t *testing.T) {
	topo, err := dv.NewTopology(
		[]dv.Service{
			{ID: "svc", Zone: "z0", Class: "std", Capacity: 100},
			{ID: "down", Zone: "z0", Class: "std", Capacity: 100},
		},
		[]dv.Dependency{{From: "svc", To: "down", Weight: 1, SampleSize: 10, ObservedAt: 1}},
		100,
	)
	if err != nil {
		t.Fatal(err)
	}
	plan := dv.Plan{
		ID: "root-wave-plan", Revision: 1, TopologyRevision: topo.Revision,
		Metric: "latency_ms",
		Assignments: []dv.Assignment{
			{UnitID: "a1", Stratum: "svc/z0/std", Cohort: dv.Treatment},
			{UnitID: "a2", Stratum: "svc/z0/std", Cohort: dv.Treatment},
			{UnitID: "c1", Stratum: "svc/z0/std", Cohort: dv.Control},
			{UnitID: "c2", Stratum: "svc/z0/std", Cohort: dv.Control},
		},
	}
	book, err := dv.NewWaveBookFromSpecs([]dv.WaveSpec{{
		ID: "w-abort", Index: 1, ServiceID: "svc", PerturbationID: "w-abort-delay",
		Kind: dv.Latency, Magnitude: 20,
		Units:         []string{"a1", "a2"},
		ExecutedUnits: []string{"a1"}, // abort after only a1 activated
		PlannedStart:  1000, PlannedEnd: 2000,
		ActualStart: 1000, ActualEnd: 1200,
		Aborted: true, Reason: "root contract abort",
	}}, "root-test")
	if err != nil {
		t.Fatal(err)
	}
	store := dv.NewEvidenceStore()
	seq := uint64(0)
	appendRow := func(id, unit, pid string, at, val int64) {
		seq++
		e := dv.Evidence{
			ID: id, Source: "root-ev", Sequence: seq, ObservedAt: at, EventTime: at,
			Kind: dv.RequestEvidence, ServiceID: "svc", UnitID: unit, LogicalRequest: id,
			Attempt: 1, Metric: "latency_ms", Value: float64(val), Success: true, PerturbationID: pid,
		}
		if _, err := store.Append(e); err != nil {
			t.Fatalf("append %s: %v", id, err)
		}
	}
	// pre window [950,1000): all four units at baseline 10.
	for _, u := range []string{"a1", "a2", "c1", "c2"} {
		appendRow("pre-"+u, u, "", 975, 10)
	}
	// post window [1000,1100) clipped to abort end 1200 not binding here;
	// only a1 is executed and perturbed; a2 was never reached and stays clean.
	appendRow("post-a1", "a1", "w-abort-delay", 1025, 30)
	appendRow("post-a2", "a2", "", 1025, 10)
	appendRow("post-c1", "c1", "", 1025, 10)
	appendRow("post-c2", "c2", "", 1025, 10)
	snap := store.Snapshot()

	opts := dv.WaveOptions{
		PreDuration: 50, PostDuration: 100, Confidence: .95,
		BootstrapIterations: 200, Seed: 11, MinimumPerCohort: 1,
	}
	report, err := dv.AnalyzeWavesWithTopology(topo, plan, book.Snapshot(), snap, opts)
	if err != nil {
		t.Fatalf("AnalyzeWavesWithTopology: %v", err)
	}
	if len(report.Results) != 1 {
		t.Fatalf("want 1 wave result, got %d", len(report.Results))
	}
	r := report.Results[0]
	if r.Status != dv.WaveAborted {
		t.Fatalf("status = %q want aborted", r.Status)
	}
	if r.ActualEnd != 1200 {
		t.Fatalf("actual end = %d want 1200", r.ActualEnd)
	}
	if len(r.TreatmentUnits) != 1 || r.TreatmentUnits[0] != "a1" {
		t.Fatalf("treatment must be the executed subset [a1], got %v", r.TreatmentUnits)
	}
	// a2 (declared but not executed) plus c1/c2 are the control pool.
	got := map[string]bool{}
	for _, u := range r.ControlUnits {
		got[u] = true
	}
	if !got["a2"] || !got["c1"] || !got["c2"] || len(r.ControlUnits) != 3 {
		t.Fatalf("abort-missed unit a2 must remain a control; got %v", r.ControlUnits)
	}
	if r.Estimate < 10 {
		t.Fatalf("expected visible effect (~20), got %.3f", r.Estimate)
	}
	if len(r.EndAnchors) == 0 || r.EndAnchors[0].ID != "fact-w-abort-aborted" {
		t.Fatalf("abort end anchor missing: %+v", r.EndAnchors)
	}
	// The exported ledger records the report and the digest is deterministic.
	ledger := dv.NewWaveLedger()
	rec, changed, err := ledger.Recompute("root", report, 1)
	if err != nil || !changed {
		t.Fatalf("ledger store changed=%v err=%v", changed, err)
	}
	if rec.Report.Digest != report.Digest {
		t.Fatalf("ledger record digest mismatch")
	}
	again, err := dv.AnalyzeWaves(plan, book.Snapshot(), snap, opts)
	if err != nil {
		t.Fatal(err)
	}
	if again.Digest != report.Digest {
		t.Fatalf("root API recompute not deterministic")
	}
}
