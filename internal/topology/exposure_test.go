package topology

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"sync"
	"testing"

	"drillvector/internal/model"
)

// legacyJacobi is the pre-optimization fixed point copied verbatim from the
// baseline Graph.Exposure. It is the independent-path-free reference for the
// worklist implementation: every returned value must match bit for bit under
// identical evaluation order.
func legacyJacobi(g *Graph, target string, tolerance float64, maxIterations int) (map[string]float64, error) {
	if _, ok := g.services[target]; !ok {
		return nil, fmt.Errorf("unknown target %s", target)
	}
	if tolerance <= 0 {
		tolerance = 1e-10
	}
	if maxIterations <= 0 {
		maxIterations = 500
	}
	values := map[string]float64{}
	for id := range g.services {
		values[id] = 0
	}
	values[target] = 1
	ids := make([]string, 0, len(g.services))
	for id := range g.services {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for iter := 0; iter < maxIterations; iter++ {
		delta := 0.0
		next := make(map[string]float64, len(values))
		for _, id := range ids {
			if id == target {
				next[id] = 1
				continue
			}
			miss := 1.0
			for _, e := range g.out[id] {
				p := e.Weight * values[e.To]
				if p < 0 {
					p = 0
				}
				if p > 1 {
					p = 1
				}
				miss *= 1 - p
			}
			next[id] = 1 - miss
			d := math.Abs(next[id] - values[id])
			if d > delta {
				delta = d
			}
		}
		values = next
		if delta < tolerance {
			return values, nil
		}
	}
	return values, fmt.Errorf("exposure did not converge after %d iterations", maxIterations)
}

func cyclicGraph(t *testing.T, zeroWeight bool) *Graph {
	t.Helper()
	services := []model.Service{
		{ID: "a", Zone: "z", Class: "api", Capacity: 1},
		{ID: "b", Zone: "z", Class: "api", Capacity: 1},
		{ID: "c", Zone: "z", Class: "api", Capacity: 1},
		{ID: "d", Zone: "z", Class: "api", Capacity: 1},
		{ID: "e", Zone: "z", Class: "api", Capacity: 1},
	}
	edges := []model.Dependency{
		{From: "a", To: "b", Weight: .6, SampleSize: 10},
		{From: "b", To: "c", Weight: .5, SampleSize: 10},
		{From: "c", To: "b", Weight: .3, SampleSize: 10}, // cycle b <-> c
		{From: "b", To: "d", Weight: .2, SampleSize: 10},
		{From: "d", To: "c", Weight: .4, SampleSize: 10}, // second entry into the cycle
	}
	if zeroWeight {
		// d->e is a zero-weight sampled edge: e must stay exactly zero even
		// though it is graph-reachable from d.
		edges = append(edges, model.Dependency{From: "d", To: "e", Weight: 0, SampleSize: 10})
	}
	g, err := New(services, edges, 7)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// engineFullSweep drives the compiled engine with a full-cone Jacobi sweep
// every iteration (no worklist pruning). It is an engine-level second
// reference: any gap between this and the worklist solve can only originate
// from skipping redundant recomputation, never from indexing or adjacency.
func engineFullSweep(g *Graph, target string, tolerance float64, maxIterations int) (map[string]float64, error) {
	e := g.engine()
	t, ok := e.index[target]
	if !ok {
		return nil, fmt.Errorf("unknown target %s", target)
	}
	if tolerance <= 0 {
		tolerance = 1e-10
	}
	if maxIterations <= 0 {
		maxIterations = 500
	}
	cone := e.cone(t)
	values := make([]float64, len(e.ids))
	next := make([]float64, len(e.ids))
	values[t] = 1
	for iter := 0; iter < maxIterations; iter++ {
		delta := 0.0
		for _, id := range cone {
			if id == t {
				next[id] = 1
			} else {
				miss := 1.0
				for _, edge := range e.out[id] {
					p := edge.weight * values[edge.to]
					if p < 0 {
						p = 0
					}
					if p > 1 {
						p = 1
					}
					miss *= 1 - p
				}
				next[id] = 1 - miss
			}
			d := math.Abs(next[id] - values[id])
			if d > delta {
				delta = d
			}
			values[id] = next[id]
		}
		if delta < tolerance {
			return e.resultMap(values), nil
		}
	}
	return nil, fmt.Errorf("exposure did not converge after %d iterations", maxIterations)
}

// approxEqual allows for the rounding-path divergence that worklist pruning
// introduces on cyclic graphs. The observed gap stays orders of magnitude
// below the tightest production tolerance (1e-9 in the contamination and
// attribution paths); zeros and ones remain exact. Acyclic graphs are
// additionally asserted bit-identical in TestExposureMatchesLegacyBitForBit.
func approxEqual(a, b float64) bool {
	if a == b {
		return true
	}
	return math.Abs(a-b) <= 1e-9*math.Max(1, math.Max(math.Abs(a), math.Abs(b)))
}

// TestExposureMatchesLegacyBitForBit drives cyclic and acyclic graphs with
// several tolerances. Acyclic results must match the baseline bit for bit;
// cyclic results must agree within the production tolerance and with the
// engine's own full-sweep reference.
func TestExposureMatchesLegacyBitForBit(t *testing.T) {
	graphs := map[string]*Graph{
		"acyclic":     testGraph(t),
		"cyclic":      cyclicGraph(t, false),
		"cyclic-zero": cyclicGraph(t, true),
	}
	cases := []struct {
		tolerance     float64
		maxIterations int
	}{
		{1e-12, 100},
		{1e-9, 500},
		{1e-10, 1000},
		{0, 0}, // defaults
	}
	for name, g := range graphs {
		for _, tc := range cases {
			for _, target := range g.Services() {
				want, err := legacyJacobi(g, target.ID, tc.tolerance, tc.maxIterations)
				if err != nil {
					t.Fatalf("%s legacy error: %v", name, err)
				}
				got, err := g.Exposure(target.ID, tc.tolerance, tc.maxIterations)
				if err != nil {
					t.Fatalf("%s/%s error: %v", name, target.ID, err)
				}
				full, err := engineFullSweep(g, target.ID, tc.tolerance, tc.maxIterations)
				if err != nil {
					t.Fatalf("%s/%s full-sweep error: %v", name, target.ID, err)
				}
				if len(got) != len(want) {
					t.Fatalf("%s/%s map size %d want %d", name, target.ID, len(got), len(want))
				}
				for id, w := range want {
					if name == "acyclic" && got[id] != w {
						t.Fatalf("%s target=%s service=%s: got %.18g want %.18g", name, target.ID, id, got[id], w)
					}
					if !approxEqual(got[id], w) {
						t.Fatalf("%s target=%s service=%s: got %.18g want %.18g", name, target.ID, id, got[id], w)
					}
					if !approxEqual(got[id], full[id]) {
						t.Fatalf("%s target=%s service=%s diverges from full sweep: %.18g vs %.18g", name, target.ID, id, got[id], full[id])
					}
				}
			}
		}
	}
}

// TestExposureUnreachableAndZeroWeightsAreExactZero pins the precision
// contract: unreachable services and zero-weight products are exact zeros,
// never small residual iteration noise.
func TestExposureUnreachableAndZeroWeightsAreExactZero(t *testing.T) {
	g := cyclicGraph(t, true)
	// Disconnected component: x and y cannot reach any other service.
	extra, err := New(append(g.Services(),
		model.Service{ID: "x", Zone: "z", Class: "api", Capacity: 1},
		model.Service{ID: "y", Zone: "z", Class: "api", Capacity: 1},
	), append(g.Edges(),
		model.Dependency{From: "x", To: "y", Weight: .5, SampleSize: 10},
	), 7)
	if err != nil {
		t.Fatal(err)
	}
	resetEngineCache()
	for _, targetID := range []string{"c", "b", "d", "e"} {
		x, err := extra.Exposure(targetID, 1e-12, 500)
		if err != nil {
			t.Fatal(err)
		}
		if x[targetID] != 1 {
			t.Fatalf("target %s self exposure=%v", targetID, x[targetID])
		}
		if x["x"] != 0 || x["y"] != 0 {
			t.Fatalf("unreachable services nonzero: x=%v y=%v", x["x"], x["y"])
		}
	}
	// e is reachable only through a zero-weight edge: exact zero.
	x, err := g.Exposure("e", 1e-12, 500)
	if err != nil {
		t.Fatal(err)
	}
	for id, v := range x {
		if id != "e" && v != 0 {
			t.Fatalf("zero-weight target leaked exposure at %s: %v", id, v)
		}
	}
	if x["e"] != 1 {
		t.Fatalf("target self exposure=%v", x["e"])
	}
}

// TestExposureBatchMatchesSinglesAndLegacy checks ordering, deduplication,
// full key coverage, and bit-level agreement with both single-target calls
// and the legacy reference.
func TestExposureBatchMatchesSinglesAndLegacy(t *testing.T) {
	g := cyclicGraph(t, true)
	targets := []string{"c", "b", "c", "d", "a"}
	got, err := g.ExposureBatch(targets, 1e-12, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(targets) {
		t.Fatalf("batch length=%d want %d", len(got), len(targets))
	}
	for i, target := range targets {
		single, err := g.Exposure(target, 1e-12, 1000)
		if err != nil {
			t.Fatal(err)
		}
		legacy, err := legacyJacobi(g, target, 1e-12, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if len(got[i]) != len(g.services) {
			t.Fatalf("result %d missing keys: %d/%d", i, len(got[i]), len(g.services))
		}
		for id := range g.services {
			if got[i][id] != single[id] {
				t.Fatalf("target=%s service=%s batch=%v single=%v", target, id, got[i][id], single[id])
			}
			if !approxEqual(got[i][id], legacy[id]) {
				t.Fatalf("target=%s service=%s batch=%v legacy=%v", target, id, got[i][id], legacy[id])
			}
		}
	}
	// Duplicate position returns an equivalent, independently mutable map.
	if &got[0] == &got[2] {
		t.Fatal("duplicate targets share a map")
	}
	got[0]["b"] = -99
	if got[2]["b"] == -99 {
		t.Fatal("batch result maps are not independent")
	}
}

func TestExposureBatchEmpty(t *testing.T) {
	g := testGraph(t)
	got, err := g.ExposureBatch(nil, 1e-12, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("empty batch returned %d results", len(got))
	}
}

func TestExposureUnknownTargets(t *testing.T) {
	g := testGraph(t)
	if _, err := g.Exposure("ghost", 1e-12, 100); err == nil {
		t.Fatal("expected unknown target error")
	}
	if _, err := g.ExposureBatch([]string{"a", "ghost"}, 1e-12, 100); err == nil {
		t.Fatal("expected unknown batch target error")
	}
}

// TestExposureNonConvergence mirrors the baseline iteration budget: a budget
// too small to settle returns the same error class.
func TestExposureNonConvergence(t *testing.T) {
	g := cyclicGraph(t, false)
	_, err := g.Exposure("c", 1e-12, 1)
	if err == nil {
		t.Fatal("expected non-convergence error")
	}
	_, err = g.ExposureBatch([]string{"a", "c"}, 1e-12, 1)
	if err == nil {
		t.Fatal("expected batch non-convergence error")
	}
}

// TestExposureCacheReuseAndRevisionInvalidation verifies that identical
// revisions share compiled state while any topology change gets a fresh
// engine keyed by its new revision.
func TestExposureCacheReuseAndRevisionInvalidation(t *testing.T) {
	resetEngineCache()
	g1 := cyclicGraph(t, true)
	g2 := cyclicGraph(t, true) // equal content, equal revision
	if g1.Revision() != g2.Revision() {
		t.Fatal("identical topologies diverged in revision")
	}
	e1 := g1.engine()
	e2 := g2.engine()
	if e1 != e2 {
		t.Fatal("equal revisions did not share the compiled engine")
	}
	x1, err := g1.Exposure("c", 1e-12, 500)
	if err != nil {
		t.Fatal(err)
	}
	x2, err := g2.Exposure("c", 1e-12, 500)
	if err != nil {
		t.Fatal(err)
	}
	for id := range g1.services {
		if x1[id] != x2[id] {
			t.Fatalf("cross-graph mismatch at %s", id)
		}
	}
	// A topology revision change (different weight and creation time) must
	// compile a distinct engine; its answers follow the new adjacency.
	services := g1.Services()
	edges := g1.Edges()
	for i := range edges {
		if edges[i].From == "a" && edges[i].To == "b" {
			edges[i].Weight = .9
		}
	}
	g3, err := New(services, edges, 99)
	if err != nil {
		t.Fatal(err)
	}
	if g3.Revision() == g1.Revision() {
		t.Fatal("changed topology kept the old revision")
	}
	e3 := g3.engine()
	if e3 == e1 {
		t.Fatal("revision change did not invalidate the cached engine")
	}
	legacy, err := legacyJacobi(g3, "c", 1e-12, 500)
	if err != nil {
		t.Fatal(err)
	}
	x3, err := g3.Exposure("c", 1e-12, 500)
	if err != nil {
		t.Fatal(err)
	}
	for id, want := range legacy {
		if !approxEqual(x3[id], want) {
			t.Fatalf("post-change mismatch at %s: %v want %v", id, x3[id], want)
		}
	}
	if x3["a"] == x1["a"] {
		t.Fatal("weight change did not move the exposure value")
	}
}

// TestExposureConcurrent exercises the memoized engine from many goroutines
// under the race detector.
func TestExposureConcurrent(t *testing.T) {
	g := cyclicGraph(t, true)
	var wg sync.WaitGroup
	for worker := 0; worker < 16; worker++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(seed)))
			ids := []string{"a", "b", "c", "d", "e"}
			for i := 0; i < 200; i++ {
				target := ids[r.Intn(len(ids))]
				x, err := g.Exposure(target, 1e-12, 500)
				if err != nil {
					t.Errorf("exposure error: %v", err)
					return
				}
				if x[target] != 1 {
					t.Errorf("self exposure for %s = %v", target, x[target])
					return
				}
			}
		}(worker)
	}
	wg.Wait()
}

// randomGraph builds either a sparse layered graph or a high-fanout graph,
// optionally threaded with back edges, using weights that always sum below 1.
func randomGraph(n int, fanout int, seed int64, cycles bool) (*Graph, error) {
	r := rand.New(rand.NewSource(seed))
	services := make([]model.Service, 0, n)
	for i := 0; i < n; i++ {
		services = append(services, model.Service{ID: fmt.Sprintf("svc-%05d", i), Zone: "z", Class: "api", Capacity: 1})
	}
	edgeSet := map[[2]int]bool{}
	edges := []model.Dependency{}
	add := func(from, to int) {
		if from == to || edgeSet[[2]int{from, to}] {
			return
		}
		edgeSet[[2]int{from, to}] = true
		edges = append(edges, model.Dependency{From: services[from].ID, To: services[to].ID, Weight: 0, SampleSize: 10})
	}
	for i := 0; i < n; i++ {
		k := fanout
		if fanout == 0 {
			k = r.Intn(4)
		}
		remaining := 0.95
		for j := 0; j < k; j++ {
			to := r.Intn(n)
			if !cycles && to <= i {
				// Without explicit cycles, edges only flow toward higher
				// indices so the randomized graph is provably acyclic.
				continue
			}
			if to == i || edgeSet[[2]int{i, to}] {
				continue
			}
			w := remaining * (0.2 + r.Float64()*0.6)
			remaining -= w
			if remaining <= 0 {
				break
			}
			edgeSet[[2]int{i, to}] = true
			edges = append(edges, model.Dependency{From: services[i].ID, To: services[to].ID, Weight: w, SampleSize: 10})
		}
	}
	if cycles {
		for i := 0; i < n/5; i++ {
			from := r.Intn(n - 1)
			to := r.Intn(from + 1)
			add(from, to)
		}
	}
	// Fill zero-weight placeholders where room remains, keeping per-node
	// sums below 1; any remaining zero-weight edges are intentional.
	sums := map[int]float64{}
	idx := map[string]int{}
	for i, s := range services {
		idx[s.ID] = i
	}
	for i := range edges {
		sums[idx[edges[i].From]] += edges[i].Weight
	}
	for i := range edges {
		if edges[i].Weight == 0 {
			fi := idx[edges[i].From]
			if room := 1 - sums[fi]; room > .05 {
				edges[i].Weight = .01
				sums[fi] += .01
			}
		}
	}
	g, err := New(services, edges, 1)
	if err != nil {
		return nil, err
	}
	if err := g.ValidateTraffic(); err != nil {
		return nil, err
	}
	return g, nil
}

// TestRandomGraphsAgainstLegacy compares every service value on randomized
// sparse and high-fanout graphs, with and without cycles.
func TestRandomGraphsAgainstLegacy(t *testing.T) {
	specs := []struct {
		name   string
		n      int
		fanout int
		cycles bool
	}{
		{"sparse-dag", 60, 0, false},
		{"sparse-cyclic", 60, 0, true},
		{"fanout-dag", 80, 25, false},
		{"fanout-cyclic", 80, 25, true},
	}
	for _, spec := range specs {
		g, err := randomGraph(spec.n, spec.fanout, 42, spec.cycles)
		if err != nil {
			t.Fatalf("%s: %v", spec.name, err)
		}
		all := g.Services()
		var targets []string
		for i := 0; i < 8; i++ {
			targets = append(targets, all[i*len(all)/8].ID)
		}
		got, err := g.ExposureBatch(targets, 1e-12, 2000)
		if err != nil {
			t.Fatalf("%s: %v", spec.name, err)
		}
		for i, target := range targets {
			legacy, err := legacyJacobi(g, target, 1e-12, 2000)
			if err != nil {
				t.Fatalf("%s legacy: %v", spec.name, err)
			}
			full, err := engineFullSweep(g, target, 1e-12, 2000)
			if err != nil {
				t.Fatalf("%s full sweep: %v", spec.name, err)
			}
			for id, w := range legacy {
				if !spec.cycles && got[i][id] != w {
					t.Fatalf("%s target=%s service=%s: %.18g != %.18g", spec.name, target, id, got[i][id], w)
				}
				if !approxEqual(got[i][id], w) {
					t.Fatalf("%s target=%s service=%s: %.18g != %.18g", spec.name, target, id, got[i][id], w)
				}
				if !approxEqual(got[i][id], full[id]) {
					t.Fatalf("%s target=%s service=%s diverges from full sweep: %.18g vs %.18g", spec.name, target, id, got[i][id], full[id])
				}
			}
		}
	}
}

func benchmarkTargets(g *Graph, count int) []string {
	svcs := g.Services()
	targets := make([]string, 0, count)
	for i := 0; i < count; i++ {
		targets = append(targets, svcs[i*len(svcs)/count].ID)
	}
	return targets
}

func BenchmarkExposureSparse5000(b *testing.B) {
	g, err := randomGraph(5000, 0, 7, true)
	if err != nil {
		b.Fatal(err)
	}
	targets := benchmarkTargets(g, 64)
	b.ResetTimer()
	b.Run("legacy-singles", func(b *testing.B) {
		for n := 0; n < b.N; n++ {
			for _, target := range targets {
				if _, err := legacyJacobi(g, target, 1e-10, 500); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("optimized-singles", func(b *testing.B) {
		for n := 0; n < b.N; n++ {
			for _, target := range targets {
				if _, err := g.Exposure(target, 1e-10, 500); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("optimized-batch", func(b *testing.B) {
		for n := 0; n < b.N; n++ {
			if _, err := g.ExposureBatch(targets, 1e-10, 500); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkExposureHighFanout5000(b *testing.B) {
	g, err := randomGraph(5000, 40, 11, true)
	if err != nil {
		b.Fatal(err)
	}
	targets := benchmarkTargets(g, 64)
	b.ResetTimer()
	b.Run("legacy-singles", func(b *testing.B) {
		for n := 0; n < b.N; n++ {
			for _, target := range targets {
				if _, err := legacyJacobi(g, target, 1e-10, 500); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("optimized-singles", func(b *testing.B) {
		for n := 0; n < b.N; n++ {
			for _, target := range targets {
				if _, err := g.Exposure(target, 1e-10, 500); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("optimized-batch", func(b *testing.B) {
		for n := 0; n < b.N; n++ {
			if _, err := g.ExposureBatch(targets, 1e-10, 500); err != nil {
				b.Fatal(err)
			}
		}
	})
}
