package planner

import (
	"sync"
	"testing"

	"drillvector/internal/model"
	"drillvector/internal/topology"
)

func fixture(t *testing.T) (*topology.Graph, Draft) {
	t.Helper()
	g, err := topology.New([]model.Service{{ID: "svc", Zone: "z", Class: "api", Capacity: 10}, {ID: "db", Zone: "z", Class: "db", Capacity: 10}}, []model.Dependency{{From: "svc", To: "db", Weight: .5}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	units := []Unit{}
	for i := 0; i < 8; i++ {
		units = append(units, Unit{ID: string(rune('a' + i)), ServiceID: "svc", Zone: "z", Class: "c"})
	}
	return g, Draft{ID: "p", TopologyRevision: g.Revision(), Seed: 4, Start: 10, End: 20, Metric: "latency_ms", Units: units, TreatmentFraction: .5, Perturbations: []model.Perturbation{{ID: "x", ServiceID: "svc", Kind: model.Latency, Magnitude: 2, Start: 12, End: 18}}}
}

func TestBuildDeterministicBalancedPlan(t *testing.T) {
	g, d := fixture(t)
	a, err := Build(d, g, 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Build(d, g, 1)
	if err != nil {
		t.Fatal(err)
	}
	da, _ := model.CanonicalDigest(a)
	db, _ := model.CanonicalDigest(b)
	if da != db {
		t.Fatal("plan not deterministic")
	}
	if err := ValidateBalance(a); err != nil {
		t.Fatal(err)
	}
}
func TestCreateRequestIdempotency(t *testing.T) {
	g, d := fixture(t)
	p, _ := Build(d, g, 1)
	r := NewRepository()
	first, err := r.Create("request-1", p)
	if err != nil {
		t.Fatal(err)
	}
	second, err := r.Create("request-1", p)
	if err != nil {
		t.Fatal(err)
	}
	if first.Revision != second.Revision {
		t.Fatal("idempotent create changed revision")
	}
}
func TestConcurrentCreateSinglePlan(t *testing.T) {
	g, d := fixture(t)
	p, _ := Build(d, g, 1)
	r := NewRepository()
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _, err := r.Create("same", p); errs <- err }()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if len(r.List()) != 1 {
		t.Fatalf("plans=%d", len(r.List()))
	}
}
func TestTransitionChecksExpectedState(t *testing.T) {
	g, d := fixture(t)
	p, _ := Build(d, g, 1)
	r := NewRepository()
	r.Create("r", p)
	if _, err := r.Transition(p.ID, model.PlanRunning, model.PlanSealed, 15); err == nil {
		t.Fatal("expected state conflict")
	}
}
