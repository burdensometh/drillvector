package scenario

import (
	"fmt"

	"drillvector/internal/model"
	"drillvector/internal/planner"
	"drillvector/internal/scheduler"
	"drillvector/internal/topology"
)

const Second int64 = 1_000_000_000

type Checkout struct {
	Graph    *topology.Graph
	Plan     model.Plan
	Profiles map[string]scheduler.Profile
	Units    []planner.Unit
}

func BuildCheckout(start int64) (Checkout, error) {
	services := []model.Service{
		{ID: "edge", Zone: "global", Class: "gateway", Capacity: 5000, Labels: map[string]string{"tier": "entry"}},
		{ID: "checkout", Zone: "zone-a", Class: "api", Capacity: 2000, Labels: map[string]string{"tier": "frontend"}},
		{ID: "catalog", Zone: "zone-a", Class: "api", Capacity: 2500, Labels: map[string]string{"tier": "backend"}},
		{ID: "payment", Zone: "zone-b", Class: "api", Capacity: 1200, Labels: map[string]string{"tier": "backend"}},
		{ID: "ledger", Zone: "zone-b", Class: "database", Capacity: 900, Labels: map[string]string{"tier": "state"}},
		{ID: "notify", Zone: "zone-c", Class: "worker", Capacity: 1800, Labels: map[string]string{"tier": "async"}},
	}
	edges := []model.Dependency{
		{From: "edge", To: "checkout", Weight: .92, SampleSize: 10000, ObservedAt: start - Second},
		{From: "checkout", To: "catalog", Weight: .55, SampleSize: 8000, ObservedAt: start - Second},
		{From: "checkout", To: "payment", Weight: .40, SampleSize: 8000, ObservedAt: start - Second},
		{From: "payment", To: "ledger", Weight: .65, SampleSize: 6000, ObservedAt: start - Second},
		{From: "payment", To: "notify", Weight: .25, SampleSize: 6000, ObservedAt: start - Second},
		{From: "catalog", To: "ledger", Weight: .08, SampleSize: 7000, ObservedAt: start - Second},
	}
	g, err := topology.New(services, edges, start-Second)
	if err != nil {
		return Checkout{}, err
	}
	if err := g.ValidateTraffic(); err != nil {
		return Checkout{}, err
	}
	var units []planner.Unit
	for _, svc := range []string{"checkout", "payment"} {
		for zone := 0; zone < 2; zone++ {
			for n := 0; n < 4; n++ {
				units = append(units, planner.Unit{ID: fmt.Sprintf("%s-z%d-%d", svc, zone, n), ServiceID: svc, Zone: fmt.Sprintf("z%d", zone), Class: "standard", Labels: map[string]string{"rack": fmt.Sprintf("r%d", n%2)}})
			}
		}
	}
	draft := planner.Draft{ID: "checkout-latency-drill", TopologyRevision: g.Revision(), Seed: 717, Start: start, End: start + 120*Second, Metric: "latency_ms", Units: units, TreatmentFraction: .5, Perturbations: []model.Perturbation{{ID: "payment-delay", ServiceID: "payment", Kind: model.Latency, Magnitude: 35, Start: start + 60*Second, End: start + 120*Second}}}
	p, err := planner.Build(draft, g, start-2*Second)
	if err != nil {
		return Checkout{}, err
	}
	profiles := map[string]scheduler.Profile{
		"edge":     {BaseLatencyMS: 8, JitterMS: 1, ErrorRate: .001, RequestsPerTick: 3},
		"checkout": {BaseLatencyMS: 20, JitterMS: 2, ErrorRate: .002, RequestsPerTick: 3},
		"catalog":  {BaseLatencyMS: 12, JitterMS: 1, ErrorRate: .001, RequestsPerTick: 3},
		"payment":  {BaseLatencyMS: 28, JitterMS: 3, ErrorRate: .004, RequestsPerTick: 3},
		"ledger":   {BaseLatencyMS: 10, JitterMS: 1, ErrorRate: .001, RequestsPerTick: 3},
		"notify":   {BaseLatencyMS: 5, JitterMS: 1, ErrorRate: .002, RequestsPerTick: 3},
	}
	return Checkout{g, p, profiles, units}, nil
}
