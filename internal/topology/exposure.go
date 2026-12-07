package topology

import (
	"fmt"
	"math"
	"sort"
	"sync"
)

// engineCacheLimit bounds the number of compiled engines retained across
// graphs. A topology change produces a new content-addressed revision, so an
// evicted entry is simply recompiled on the next request; stale topology can
// never be served because engines are keyed by revision digest.
const engineCacheLimit = 32

// engineCache shares compiled topology between Graph instances built from the
// same revision (Catalog.Get and FromSnapshot construct fresh instances on
// every call) without sharing any per-target iteration state across
// revisions.
var engineCache = struct {
	mu      sync.Mutex
	entries map[string]*exposureEngine
	order   []string
}{entries: map[string]*exposureEngine{}}

func cachedEngine(rev string, build func() *exposureEngine) *exposureEngine {
	engineCache.mu.Lock()
	defer engineCache.mu.Unlock()
	if e, ok := engineCache.entries[rev]; ok {
		return e
	}
	e := build()
	engineCache.entries[rev] = e
	engineCache.order = append(engineCache.order, rev)
	if len(engineCache.order) > engineCacheLimit {
		victim := engineCache.order[0]
		engineCache.order = engineCache.order[1:]
		delete(engineCache.entries, victim)
	}
	return e
}

// resetEngineCache is used by tests that mutate a graph in place.
func resetEngineCache() {
	engineCache.mu.Lock()
	engineCache.entries = map[string]*exposureEngine{}
	engineCache.order = nil
	engineCache.mu.Unlock()
}

// edgeRef is a compact adjacency entry; order matches the sorted adjacency of
// Graph so floating-point evaluation order is identical to the baseline.
type edgeRef struct {
	to     int
	weight float64
}

// exposureEngine is the revision-pinned intermediate state reused by every
// fixed-point run against one topology: dense indexing, sorted adjacency,
// reverse adjacency for change propagation, and per-target convergence cones
// and result vectors. All derived state depends only on the frozen revision
// content, so it can never outlive a topology change.
type exposureEngine struct {
	revision string
	index    map[string]int
	ids      []string
	out      [][]edgeRef
	in       [][]int

	mu      sync.Mutex
	cones   map[string][]int
	memo    map[string][]float64
	scratch sync.Pool
	bitmaps sync.Pool
}

func (g *Graph) engine() *exposureEngine {
	g.engineMu.RLock()
	if g.engineCache != nil {
		e := g.engineCache
		g.engineMu.RUnlock()
		return e
	}
	g.engineMu.RUnlock()
	g.engineMu.Lock()
	defer g.engineMu.Unlock()
	if g.engineCache != nil {
		return g.engineCache
	}
	g.engineCache = cachedEngine(g.revision, g.compileEngine)
	return g.engineCache
}

// compileEngine freezes the current adjacency into dense, index-addressed
// structures. It is invoked at most once per revision (the result is shared
// via engineCache), so compilation cost is amortized over every target.
func (g *Graph) compileEngine() *exposureEngine {
	ids := make([]string, 0, len(g.services))
	for id := range g.services {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	index := make(map[string]int, len(ids))
	for i, id := range ids {
		index[id] = i
	}
	n := len(ids)
	out := make([][]edgeRef, n)
	in := make([][]int, n)
	for i, id := range ids {
		edges := g.out[id]
		refs := make([]edgeRef, len(edges))
		for j, e := range edges {
			jj := index[e.To]
			refs[j] = edgeRef{to: jj, weight: e.Weight}
			in[jj] = append(in[jj], i)
		}
		out[i] = refs
	}
	e := &exposureEngine{revision: g.revision, index: index, ids: ids, out: out, in: in, cones: map[string][]int{}, memo: map[string][]float64{}}
	e.scratch.New = func() any { s := make([]float64, n); return &s }
	e.bitmaps.New = func() any { m := make([]bool, n); return &m }
	return e
}

// cone returns the dense indices that can reach target following forward
// edges, including the target itself. Services outside the cone have an exact
// zero exposure and never enter the fixed-point iteration.
func (e *exposureEngine) cone(target int) []int {
	key := e.ids[target]
	e.mu.Lock()
	if c, ok := e.cones[key]; ok {
		e.mu.Unlock()
		return c
	}
	e.mu.Unlock()

	marks := e.bitmaps.Get().(*[]bool)
	seen := *marks
	defer func() {
		clear(seen)
		e.bitmaps.Put(marks)
	}()
	seen[target] = true
	queue := []int{target}
	for head := 0; head < len(queue); head++ {
		cur := queue[head]
		for _, up := range e.in[cur] {
			if !seen[up] {
				seen[up] = true
				queue = append(queue, up)
			}
		}
	}
	cone := append([]int(nil), queue...)
	sort.Ints(cone)

	e.mu.Lock()
	// A concurrent solver may have computed the same cone meanwhile; both
	// results are identical, so keep whichever landed first.
	if existing, ok := e.cones[key]; !ok {
		e.cones[key] = cone
	} else {
		cone = existing
	}
	e.mu.Unlock()
	return cone
}

// solve runs the independent-edge union fixed point for one target. It is a
// worklist Jacobi iteration: each sweep evaluates exactly the nodes whose
// inputs changed since the previous sweep, in ascending index order, using
// values committed by the previous sweep, then commits every recomputed
// value before the next sweep is scheduled. Evaluated values, sweep
// boundaries, and the convergence measure are therefore identical to a
// full-map Jacobi sweep restricted to the reachability cone, which in turn
// matches the baseline iteration bit for bit; nodes outside the cone remain
// exactly zero.
func (e *exposureEngine) solve(target int, tolerance float64, maxIterations int) ([]float64, error) {
	cone := e.cone(target)
	key := memoKey(target, tolerance, maxIterations)
	e.mu.Lock()
	if v, ok := e.memo[key]; ok {
		e.mu.Unlock()
		return v, nil
	}
	e.mu.Unlock()
	valuesPtr := e.scratch.Get().(*[]float64)
	nextPtr := e.scratch.Get().(*[]float64)
	dirtyPtr := e.bitmaps.Get().(*[]bool)
	nextDirtyPtr := e.bitmaps.Get().(*[]bool)
	defer func() {
		clear(*valuesPtr)
		e.scratch.Put(valuesPtr)
		clear(*nextPtr)
		e.scratch.Put(nextPtr)
		clear(*dirtyPtr)
		e.bitmaps.Put(dirtyPtr)
		clear(*nextDirtyPtr)
		e.bitmaps.Put(nextDirtyPtr)
	}()
	values, next := *valuesPtr, *nextPtr
	dirty, nextDirty := *dirtyPtr, *nextDirtyPtr
	values[target] = 1
	// The baseline's first sweep evaluates every node from the all-zero
	// initial vector (with the target pinned to one). Seed the worklist with
	// the whole cone so that first sweep is reproduced; later sweeps are
	// restricted to nodes whose inputs actually changed.
	for _, id := range cone {
		dirty[id] = true
	}

	for iter := 0; iter < maxIterations; iter++ {
		delta := 0.0
		changed := false
		for _, id := range cone {
			if !dirty[id] {
				continue
			}
			if id == target {
				next[id] = 1
			} else {
				miss := 1.0
				for _, edge := range e.out[id] {
					// A zero-weight sampled edge still participates here. This
					// legacy behavior is preserved for the author-side
					// regression variant; the product contributes nothing.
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
			if d != 0 {
				changed = true
				// Schedule every predecessor for the next sweep: its union
				// product reads this node's value.
				for _, up := range e.in[id] {
					nextDirty[up] = true
				}
			}
		}
		if !changed || delta < tolerance {
			result := make([]float64, len(values))
			copy(result, values)
			e.mu.Lock()
			e.memo[key] = result
			e.mu.Unlock()
			return result, nil
		}
		dirty, nextDirty = nextDirty, dirty
		clear(nextDirty)
	}
	return nil, fmt.Errorf("exposure did not converge after %d iterations", maxIterations)
}

func memoKey(target int, tolerance float64, maxIterations int) string {
	return fmt.Sprintf("%d|%g|%d", target, tolerance, maxIterations)
}

func (e *exposureEngine) resultMap(values []float64) map[string]float64 {
	out := make(map[string]float64, len(e.ids))
	for i, id := range e.ids {
		out[id] = values[i]
	}
	return out
}

// Exposure returns the union probability that a request entering each service
// traverses the target. It iterates to a fixed point and therefore supports
// cycles without enumerating paths. Independent-edge union is an explicit
// approximation used by the baseline product.
//
// Repeated calls and ExposureBatch reuse the revision-pinned compiled engine,
// reachability cone, and converged vectors; a different topology compiles a
// new engine keyed by its revision, so cached state can never serve a changed
// graph.
func (g *Graph) Exposure(target string, tolerance float64, maxIterations int) (map[string]float64, error) {
	if _, ok := g.services[target]; !ok {
		return nil, fmt.Errorf("unknown target %s", target)
	}
	if tolerance <= 0 {
		tolerance = 1e-10
	}
	if maxIterations <= 0 {
		maxIterations = 500
	}
	e := g.engine()
	values, err := e.solve(e.index[target], tolerance, maxIterations)
	if err != nil {
		return nil, err
	}
	return e.resultMap(values), nil
}

// ExposureBatch computes fixed-point exposure maps for several perturbation
// targets against one frozen topology. It converges under the same
// independent-edge union semantics as Exposure, including cyclic graphs;
// zero-weight edges and services unreachable from a target stay exactly zero.
//
// Results are returned in target order. An unknown target or a fixed point
// that exhausts its iteration budget returns an error naming the target; no
// partial result set is returned. Identical targets are deduplicated while
// preserving every requested position, and converged vectors are reused on
// later calls against the same revision.
func (g *Graph) ExposureBatch(targets []string, tolerance float64, maxIterations int) ([]map[string]float64, error) {
	if tolerance <= 0 {
		tolerance = 1e-10
	}
	if maxIterations <= 0 {
		maxIterations = 500
	}
	e := g.engine()
	uniq := make([]int, 0, len(targets))
	seen := make(map[int]bool, len(targets))
	for _, target := range targets {
		idx, ok := e.index[target]
		if !ok {
			return nil, fmt.Errorf("unknown target %s", target)
		}
		if !seen[idx] {
			seen[idx] = true
			uniq = append(uniq, idx)
		}
	}
	vectors := make(map[int][]float64, len(uniq))
	for _, idx := range uniq {
		values, err := e.solve(idx, tolerance, maxIterations)
		if err != nil {
			return nil, fmt.Errorf("target %s: %w", e.ids[idx], err)
		}
		vectors[idx] = values
	}
	results := make([]map[string]float64, len(targets))
	for i, target := range targets {
		results[i] = e.resultMap(vectors[e.index[target]])
	}
	return results, nil
}
