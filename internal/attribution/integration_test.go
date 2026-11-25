package attribution

import (
	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/scenario"
	"drillvector/internal/scheduler"
	"math"
	"testing"
)

func TestCheckoutAttributionAndReference(t *testing.T) {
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
	opts := Options{PreWindow: pre, PostWindow: post, Confidence: .95, BootstrapIterations: 500, Seed: 4, DeduplicateRetries: true, ExcludeOverlap: true, MinimumPerCohort: 2}
	result, err := (&Engine{Graph: sc.Graph}).Analyze(sc.Plan, store.Snapshot(), opts)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := IndependentReference(sc.Plan, store.Snapshot(), pre, post)
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(result.Interval.Estimate-ref) > 1e-9 {
		t.Fatalf("estimate=%f ref=%f", result.Interval.Estimate, ref)
	}
	if result.Interval.Estimate < 10 {
		t.Fatalf("expected visible treatment effect, got %f", result.Interval.Estimate)
	}
}
