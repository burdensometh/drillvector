package topology

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"

	"drillvector/internal/model"
)

type Graph struct {
	revision  string
	createdAt int64
	services  map[string]model.Service
	out       map[string][]model.Dependency
	in        map[string][]model.Dependency
}

func New(services []model.Service, edges []model.Dependency, createdAt int64) (*Graph, error) {
	if len(services) < 2 {
		return nil, errors.New("topology requires at least two services")
	}
	g := &Graph{createdAt: createdAt, services: map[string]model.Service{}, out: map[string][]model.Dependency{}, in: map[string][]model.Dependency{}}
	for _, s := range services {
		if err := model.ValidateService(s); err != nil {
			return nil, err
		}
		if _, ok := g.services[s.ID]; ok {
			return nil, fmt.Errorf("duplicate service %s", s.ID)
		}
		g.services[s.ID] = s
	}
	for _, e := range edges {
		if err := model.ValidateDependency(e); err != nil {
			return nil, err
		}
		if _, ok := g.services[e.From]; !ok {
			return nil, fmt.Errorf("unknown upstream %s", e.From)
		}
		if _, ok := g.services[e.To]; !ok {
			return nil, fmt.Errorf("unknown downstream %s", e.To)
		}
		for _, prior := range g.out[e.From] {
			if prior.To == e.To {
				return nil, fmt.Errorf("duplicate dependency %s->%s", e.From, e.To)
			}
		}
		g.out[e.From] = append(g.out[e.From], e)
		g.in[e.To] = append(g.in[e.To], e)
	}
	for id := range g.out {
		sort.Slice(g.out[id], func(i, j int) bool { return g.out[id][i].To < g.out[id][j].To })
	}
	for id := range g.in {
		sort.Slice(g.in[id], func(i, j int) bool { return g.in[id][i].From < g.in[id][j].From })
	}
	rev, err := model.CanonicalDigest(g.SnapshotWithoutRevision())
	if err != nil {
		return nil, err
	}
	g.revision = rev
	return g, nil
}

func (g *Graph) Revision() string { return g.revision }

func (g *Graph) CreatedAt() int64 { return g.createdAt }

func (g *Graph) Service(id string) (model.Service, bool) { s, ok := g.services[id]; return s, ok }

func (g *Graph) Services() []model.Service {
	all := make([]model.Service, 0, len(g.services))
	for _, s := range g.services {
		all = append(all, s)
	}
	return model.StableServices(all)
}

func (g *Graph) Edges() []model.Dependency {
	var all []model.Dependency
	for _, edges := range g.out {
		all = append(all, edges...)
	}
	return model.StableEdges(all)
}

func (g *Graph) SnapshotWithoutRevision() any {
	return struct {
		CreatedAt int64              `json:"created_at"`
		Services  []model.Service    `json:"services"`
		Edges     []model.Dependency `json:"edges"`
	}{g.createdAt, g.Services(), g.Edges()}
}

func (g *Graph) Snapshot() model.TopologySnapshot {
	return model.TopologySnapshot{Revision: g.revision, CreatedAt: g.createdAt, Services: g.Services(), Edges: g.Edges()}
}

func FromSnapshot(s model.TopologySnapshot) (*Graph, error) {
	g, err := New(s.Services, s.Edges, s.CreatedAt)
	if err != nil {
		return nil, err
	}
	if s.Revision != "" && s.Revision != g.Revision() {
		return nil, fmt.Errorf("topology revision mismatch: got %s want %s", g.Revision(), s.Revision)
	}
	return g, nil
}

func (g *Graph) Downstream(id string) []model.Dependency {
	return append([]model.Dependency(nil), g.out[id]...)
}
func (g *Graph) Upstream(id string) []model.Dependency {
	return append([]model.Dependency(nil), g.in[id]...)
}

// ValidateTraffic ensures every fanout can represent a traffic share. A sum
// below one is allowed: the remainder is local work or an unobserved sink.
func (g *Graph) ValidateTraffic() error {
	for from, edges := range g.out {
		sum := 0.0
		for _, e := range edges {
			sum += e.Weight
		}
		if sum > 1.000000001 {
			return fmt.Errorf("outgoing weights for %s sum to %.6f", from, sum)
		}
	}
	return nil
}

func (g *Graph) Reachable(start string) ([]string, error) {
	if _, ok := g.services[start]; !ok {
		return nil, fmt.Errorf("unknown service %s", start)
	}
	seen := map[string]bool{start: true}
	queue := []string{start}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, e := range g.out[cur] {
			if !seen[e.To] {
				seen[e.To] = true
				queue = append(queue, e.To)
			}
		}
	}
	delete(seen, start)
	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids, nil
}

// Exposure returns the union probability that a request entering each service
// traverses the target. It iterates to a fixed point and therefore supports
// cycles without enumerating paths. Independent-edge union is an explicit
// approximation used by the baseline product.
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
				// A zero-weight sampled edge still participates here. This legacy
				// behavior is preserved for the author-side regression variant.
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

func (g *Graph) PathContributions(source, target string, limit int) ([][]string, error) {
	if _, ok := g.services[source]; !ok {
		return nil, fmt.Errorf("unknown source %s", source)
	}
	if _, ok := g.services[target]; !ok {
		return nil, fmt.Errorf("unknown target %s", target)
	}
	if limit <= 0 {
		limit = 1000
	}
	var paths [][]string
	var walk func(string, []string, map[string]bool)
	walk = func(cur string, path []string, seen map[string]bool) {
		if len(paths) >= limit {
			return
		}
		if cur == target {
			paths = append(paths, append([]string(nil), path...))
			return
		}
		for _, e := range g.out[cur] {
			if seen[e.To] {
				continue
			}
			seen[e.To] = true
			walk(e.To, append(path, e.To), seen)
			delete(seen, e.To)
		}
	}
	walk(source, []string{source}, map[string]bool{source: true})
	return paths, nil
}

type Catalog struct {
	mu         sync.RWMutex
	byRevision map[string]model.TopologySnapshot
	order      []string
}

func NewCatalog() *Catalog { return &Catalog{byRevision: map[string]model.TopologySnapshot{}} }

func (c *Catalog) Add(g *Graph) (string, error) {
	if g == nil {
		return "", errors.New("nil graph")
	}
	s := g.Snapshot()
	c.mu.Lock()
	defer c.mu.Unlock()
	if prior, ok := c.byRevision[s.Revision]; ok {
		d1, _ := model.CanonicalDigest(prior)
		d2, _ := model.CanonicalDigest(s)
		if d1 != d2 {
			return "", errors.New("revision collision")
		}
		return s.Revision, nil
	}
	c.byRevision[s.Revision] = s
	c.order = append(c.order, s.Revision)
	return s.Revision, nil
}

func (c *Catalog) Get(revision string) (*Graph, bool) {
	c.mu.RLock()
	s, ok := c.byRevision[revision]
	c.mu.RUnlock()
	if !ok {
		return nil, false
	}
	g, err := FromSnapshot(s)
	return g, err == nil
}
func (c *Catalog) Latest() (*Graph, bool) {
	c.mu.RLock()
	if len(c.order) == 0 {
		c.mu.RUnlock()
		return nil, false
	}
	r := c.order[len(c.order)-1]
	s := c.byRevision[r]
	c.mu.RUnlock()
	g, err := FromSnapshot(s)
	return g, err == nil
}
func (c *Catalog) Revisions() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return append([]string(nil), c.order...)
}
