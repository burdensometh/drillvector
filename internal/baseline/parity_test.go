package baseline

import (
	"math"
	"testing"

	"drillvector/internal/attribution"
	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/scenario"
	"drillvector/internal/scheduler"
)

func newSimulator(sc scenario.Checkout, store *observe.Store) *scheduler.Simulator {
	return &scheduler.Simulator{Graph: sc.Graph, Plan: sc.Plan, Store: store, Config: scheduler.Config{Tick: scenario.Second, Ticks: 120, Seed: 99, Profiles: sc.Profiles, RetryFailures: true, MaxAttempts: 2}}
}

// TestBucketsParityAttributionEngine proves the correction recomputes the same
// strata, window identity, cohort counts and exclusion reasons as the owning
// attribution report, so a revision's buckets can always be reconciled.
func TestBucketsParityAttributionEngine(t *testing.T) {
	start := int64(1_800_000_000) * scenario.Second
	sc, err := scenario.BuildCheckout(start)
	if err != nil {
		t.Fatal(err)
	}
	store := observe.NewMemory()
	if _, err := newSimulator(sc, store).Run(); err != nil {
		t.Fatal(err)
	}
	pre := model.Window{Start: start, End: start + 60*scenario.Second}
	post := model.Window{Start: start + 60*scenario.Second, End: start + 120*scenario.Second}
	opts := attribution.Options{PreWindow: pre, PostWindow: post, Confidence: .95, BootstrapIterations: 500, Seed: 4, DeduplicateRetries: true, ExcludeOverlap: true, MinimumPerCohort: 2}
	attr, err := (&attribution.Engine{Graph: sc.Graph}).Analyze(sc.Plan, store.Snapshot(), opts)
	if err != nil {
		t.Fatal(err)
	}
	// The baseline reference reuses the same analysis windows; the checkout
	// service hosts experiment units but is never perturbed, and the simulator
	// emits its evidence in every window.
	ref, err := NewReference("checkout-baseline", sc.Graph.Revision(), "checkout", "latency_ms", pre, post, 2)
	if err != nil {
		t.Fatal(err)
	}
	corr, err := (&Corrector{Graph: sc.Graph, Reference: ref}).Correct(sc.Plan, store.Snapshot(), attr.Digest, attr.Excluded, start)
	if err != nil {
		t.Fatal(err)
	}
	if len(corr.Buckets) != len(attr.Buckets) {
		t.Fatalf("bucket count: correction=%d attribution=%d", len(corr.Buckets), len(attr.Buckets))
	}
	for i, ab := range attr.Buckets {
		cb := corr.Buckets[i]
		if cb.Stratum != ab.Stratum {
			t.Fatalf("stratum order mismatch at %d: %s vs %s", i, cb.Stratum, ab.Stratum)
		}
		if cb.WindowStart != ab.WindowStart || cb.WindowEnd != ab.WindowEnd {
			t.Fatalf("window mismatch on %s", cb.Stratum)
		}
		if cb.TreatmentN != ab.TreatmentN || cb.ControlN != ab.ControlN {
			t.Fatalf("cohort counts mismatch on %s", cb.Stratum)
		}
		if math.Abs(cb.TreatmentPre-ab.TreatmentPre) > 1e-9 || math.Abs(cb.ControlPre-ab.ControlPre) > 1e-9 {
			t.Fatalf("pre means mismatch on %s", cb.Stratum)
		}
		if math.Abs(cb.TreatmentPost-ab.TreatmentSum/float64(ab.TreatmentN)) > 1e-9 {
			t.Fatalf("treatment post mean mismatch on %s", cb.Stratum)
		}
		if (cb.Status == StatusUncorrectable && cb.Reason == ReasonInsufficientObservations) != ab.Contaminated {
			t.Fatalf("insufficient-data flag mismatch on %s", cb.Stratum)
		}
	}
	if len(corr.Excluded) != len(attr.Excluded) {
		t.Fatalf("exclusion count: correction=%d attribution=%d", len(corr.Excluded), len(attr.Excluded))
	}
	for id, reason := range attr.Excluded {
		if corr.Excluded[id] != reason {
			t.Fatalf("exclusion reason mismatch for %s: %q vs %q", id, corr.Excluded[id], reason)
		}
	}
	if corr.AttributionDigest != attr.Digest {
		t.Fatal("correction must pin the owning attribution digest")
	}
	// On every correctable bucket the residual DiD equals the raw DiD the
	// attribution engine estimates from.
	for _, cb := range corr.Buckets {
		if cb.Status != StatusCorrectable {
			continue
		}
		rawDiD := cb.TreatmentRawChange - cb.ControlRawChange
		if math.Abs(cb.ResidualDifferenceInDifferences-rawDiD) > 1e-9 {
			t.Fatalf("residual DiD diverged from raw DiD on %s", cb.Stratum)
		}
	}
}
