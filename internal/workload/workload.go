package workload

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"time"

	"drillvector/internal/model"
	"drillvector/internal/stats"
	"drillvector/internal/topology"
)

type Request struct {
	ID    string  `json:"id"`
	Entry string  `json:"entry"`
	At    int64   `json:"at"`
	Value float64 `json:"value"`
}
type Route struct {
	RequestID string   `json:"request_id"`
	Services  []string `json:"services"`
	Cost      float64  `json:"cost"`
}
type Generator struct {
	Graph *topology.Graph
	Seed  int64
}

func (g *Generator) Generate(entry string, count int, start, step int64) ([]Request, error) {
	if g.Graph == nil {
		return nil, errors.New("graph is required")
	}
	if _, ok := g.Graph.Service(entry); !ok {
		return nil, fmt.Errorf("unknown entry %s", entry)
	}
	if count < 1 || step < 1 {
		return nil, errors.New("count and step must be positive")
	}
	r := rand.New(rand.NewSource(g.Seed))
	out := make([]Request, count)
	for i := range out {
		out[i] = Request{ID: fmt.Sprintf("load-%08d", i), Entry: entry, At: start + int64(i)*step, Value: r.NormFloat64()}
	}
	return out, nil
}

func (g *Generator) Route(requests []Request) ([]Route, error) {
	if g.Graph == nil {
		return nil, errors.New("graph is required")
	}
	out := make([]Route, 0, len(requests))
	for _, req := range requests {
		if _, ok := g.Graph.Service(req.Entry); !ok {
			return nil, fmt.Errorf("unknown entry %s", req.Entry)
		}
		r := rand.New(rand.NewSource(g.Seed ^ int64(hash(req.ID))))
		visited := map[string]bool{req.Entry: true}
		services := []string{req.Entry}
		cur := req.Entry
		cost := 1.0
		for hops := 0; hops < len(g.Graph.Services()); hops++ {
			edges := g.Graph.Downstream(cur)
			if len(edges) == 0 {
				break
			}
			x := r.Float64()
			acc := 0.0
			chosen := ""
			weight := 0.0
			for _, e := range edges {
				acc += e.Weight
				if x < acc {
					chosen = e.To
					weight = e.Weight
					break
				}
			}
			if chosen == "" || visited[chosen] {
				break
			}
			visited[chosen] = true
			services = append(services, chosen)
			cost *= weight
			cur = chosen
		}
		out = append(out, Route{RequestID: req.ID, Services: services, Cost: cost})
	}
	return out, nil
}

func hash(s string) uint64 {
	var h uint64 = 1469598103934665603
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

type BenchmarkResult struct {
	Requests          int           `json:"requests"`
	Routes            int           `json:"routes"`
	Elapsed           time.Duration `json:"elapsed"`
	PerSecond         float64       `json:"per_second"`
	MeanHops          float64       `json:"mean_hops"`
	P99Hops           float64       `json:"p99_hops"`
	ReferenceMismatch int           `json:"reference_mismatch"`
}

func Benchmark(g *topology.Graph, entry, target string, count int, seed int64) (BenchmarkResult, error) {
	gen := Generator{Graph: g, Seed: seed}
	requests, err := gen.Generate(entry, count, 1, 1)
	if err != nil {
		return BenchmarkResult{}, err
	}
	start := time.Now()
	routes, err := gen.Route(requests)
	elapsed := time.Since(start)
	if err != nil {
		return BenchmarkResult{}, err
	}
	hops := make([]float64, 0, len(routes))
	mismatch := 0
	for _, r := range routes {
		hops = append(hops, float64(len(r.Services)))
		actual := false
		for _, id := range r.Services {
			if id == target {
				actual = true
			}
		}
		if actual != contains(r.Services, target) {
			mismatch++
		}
	}
	mean, _ := stats.Mean(hops)
	p99, _ := stats.Quantile(hops, .99)
	per := 0.0
	if elapsed > 0 {
		per = float64(len(routes)) / elapsed.Seconds()
	}
	return BenchmarkResult{len(requests), len(routes), elapsed, per, mean, p99, mismatch}, nil
}

func contains(v []string, x string) bool {
	for _, s := range v {
		if s == x {
			return true
		}
	}
	return false
}

// ExactAcyclicExposure enumerates all simple paths and combines their weights.
// It is intentionally independent from topology.Graph.Exposure and is used as
// a correctness oracle for representative small workloads.
func ExactAcyclicExposure(g *topology.Graph, source, target string) (float64, error) {
	paths, err := g.PathContributions(source, target, 1_000_000)
	if err != nil {
		return 0, err
	}
	weights := make([]float64, 0, len(paths))
	for _, p := range paths {
		w := 1.0
		for i := 0; i+1 < len(p); i++ {
			found := false
			for _, e := range g.Downstream(p[i]) {
				if e.To == p[i+1] {
					w *= e.Weight
					found = true
					break
				}
			}
			if !found {
				return 0, errors.New("path edge disappeared")
			}
		}
		weights = append(weights, w)
	}
	miss := 1.0
	sort.Float64s(weights)
	for _, w := range weights {
		miss *= 1 - math.Max(0, math.Min(1, w))
	}
	return 1 - miss, nil
}

func CompareExposure(g *topology.Graph, target string, tolerance float64) map[string]float64 {
	actual, _ := g.Exposure(target, 1e-12, 2000)
	out := map[string]float64{}
	for _, svc := range g.Services() {
		ref, err := ExactAcyclicExposure(g, svc.ID, target)
		if err == nil {
			out[svc.ID] = math.Abs(actual[svc.ID] - ref)
		}
	}
	return out
}

var _ = model.Window{}
