package drillvector_test

import (
	"math"
	"testing"

	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/scenario"
	"drillvector/internal/scheduler"

	dv "drillvector"
)

func TestBaselineCorrectionPublicContract(t *testing.T) {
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
	pre := model.Window{Start: start, End: start + 60*scenario.Second}
	post := model.Window{Start: start + 60*scenario.Second, End: start + 120*scenario.Second}
	ref, err := dv.NewBaselineReference("checkout-baseline", sc.Graph.Revision(), "checkout", sc.Plan.Metric, pre, post, 2)
	if err != nil {
		t.Fatal(err)
	}
	if ref.Digest == "" {
		t.Fatal("frozen reference must carry a digest")
	}
	snap := store.Snapshot()
	report, err := dv.CorrectAgainstBaseline(sc.Graph.Snapshot(), sc.Plan, snap, ref, "", nil, start)
	if err != nil {
		t.Fatal(err)
	}
	if report.Correctable == 0 || report.Uncorrectable != 0 {
		t.Fatalf("correctable=%d uncorrectable=%d", report.Correctable, report.Uncorrectable)
	}
	ledger := dv.NewCorrectionLedger()
	rec1, err := ledger.Append(report)
	if err != nil {
		t.Fatal(err)
	}
	rec2, err := ledger.Append(report)
	if err != nil {
		t.Fatal(err)
	}
	if rec1.Revision != 1 || rec2.Revision != 1 {
		t.Fatalf("identical inputs must not open a new revision: %d %d", rec1.Revision, rec2.Revision)
	}
	recomputed, err := dv.RecomputeBaselineCorrection(sc.Graph.Snapshot(), sc.Plan, snap, ref, rec1)
	if err != nil {
		t.Fatal(err)
	}
	if recomputed.Digest != report.Digest {
		t.Fatal("recomputation must reproduce the stored revision digest")
	}
	// A reference service without journal coverage is reported, never borrowed.
	gapRef, err := dv.NewBaselineReference("edge-baseline", sc.Graph.Revision(), "edge", sc.Plan.Metric, pre, post, 2)
	if err != nil {
		t.Fatal(err)
	}
	gapped, err := dv.CorrectAgainstBaseline(sc.Graph.Snapshot(), sc.Plan, snap, gapRef, "", nil, start)
	if err != nil {
		t.Fatal(err)
	}
	if gapped.Correctable != 0 {
		t.Fatal("uncovered baseline must leave every bucket uncorrectable")
	}
	for _, b := range gapped.Buckets {
		if b.Status != dv.BaselineUncorrectable || b.Reason != dv.BaselineReasonCoverage || math.Abs(b.CommonDrift) > 0 {
			t.Fatalf("uncovered baseline must not supply drift: %+v", b)
		}
	}
}
