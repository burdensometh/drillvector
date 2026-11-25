package planner

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	"drillvector/internal/model"
	"drillvector/internal/topology"
)

type Unit struct {
	ID        string            `json:"id"`
	ServiceID string            `json:"service_id"`
	Zone      string            `json:"zone"`
	Class     string            `json:"class"`
	Labels    map[string]string `json:"labels,omitempty"`
}

type Draft struct {
	ID                string
	TopologyRevision  string
	Seed              uint64
	Start, End        int64
	Metric            string
	Units             []Unit
	Perturbations     []model.Perturbation
	TreatmentFraction float64
}

func stableBucket(seed uint64, planID, unitID string) uint64 {
	h := sha256.New()
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], seed)
	h.Write(b[:])
	h.Write([]byte{0})
	h.Write([]byte(planID))
	h.Write([]byte{0})
	h.Write([]byte(unitID))
	return binary.BigEndian.Uint64(h.Sum(nil)[:8])
}

func stratum(u Unit) string { return strings.Join([]string{u.ServiceID, u.Zone, u.Class}, "/") }

func ValidateDraft(d Draft, g *topology.Graph) error {
	if g == nil {
		return errors.New("topology is required")
	}
	if d.ID == "" || d.Metric == "" {
		return errors.New("plan id and metric are required")
	}
	if d.TopologyRevision != g.Revision() {
		return fmt.Errorf("topology revision %s is not loaded", d.TopologyRevision)
	}
	if d.Start >= d.End {
		return errors.New("plan window is empty")
	}
	if d.TreatmentFraction <= 0 || d.TreatmentFraction >= 1 {
		return errors.New("treatment fraction must be between zero and one")
	}
	if len(d.Units) < 4 {
		return errors.New("at least four units are required")
	}
	seen := map[string]bool{}
	for _, u := range d.Units {
		if u.ID == "" {
			return errors.New("unit id is required")
		}
		if seen[u.ID] {
			return fmt.Errorf("duplicate unit %s", u.ID)
		}
		seen[u.ID] = true
		if _, ok := g.Service(u.ServiceID); !ok {
			return fmt.Errorf("unit %s references unknown service %s", u.ID, u.ServiceID)
		}
	}
	seenP := map[string]bool{}
	for _, p := range d.Perturbations {
		if err := model.ValidatePerturbation(p); err != nil {
			return err
		}
		if seenP[p.ID] {
			return fmt.Errorf("duplicate perturbation %s", p.ID)
		}
		seenP[p.ID] = true
		if _, ok := g.Service(p.ServiceID); !ok {
			return fmt.Errorf("perturbation %s references unknown service", p.ID)
		}
		if p.Start < d.Start || p.End > d.End {
			return fmt.Errorf("perturbation %s falls outside plan window", p.ID)
		}
	}
	return nil
}

func Build(d Draft, g *topology.Graph, createdAt int64) (model.Plan, error) {
	if err := ValidateDraft(d, g); err != nil {
		return model.Plan{}, err
	}
	groups := map[string][]Unit{}
	for _, u := range d.Units {
		groups[stratum(u)] = append(groups[stratum(u)], u)
	}
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	assign := make([]model.Assignment, 0, len(d.Units))
	for _, k := range keys {
		units := groups[k]
		sort.Slice(units, func(i, j int) bool {
			bi := stableBucket(d.Seed, d.ID, units[i].ID)
			bj := stableBucket(d.Seed, d.ID, units[j].ID)
			if bi == bj {
				return units[i].ID < units[j].ID
			}
			return bi < bj
		})
		want := int(float64(len(units))*d.TreatmentFraction + 0.5)
		if want < 1 && len(units) > 1 {
			want = 1
		}
		if want >= len(units) && len(units) > 1 {
			want = len(units) - 1
		}
		for i, u := range units {
			cohort := model.Control
			if i < want {
				cohort = model.Treatment
			}
			assign = append(assign, model.Assignment{UnitID: u.ID, Stratum: k, Cohort: cohort, Bucket: stableBucket(d.Seed, d.ID, u.ID)})
		}
	}
	sort.Slice(assign, func(i, j int) bool { return assign[i].UnitID < assign[j].UnitID })
	p := model.Plan{ID: d.ID, Revision: 1, TopologyRevision: d.TopologyRevision, Seed: d.Seed, State: model.PlanScheduled, Start: d.Start, End: d.End, Metric: d.Metric, Assignments: assign, Perturbations: append([]model.Perturbation(nil), d.Perturbations...), CreatedAt: createdAt}
	return p, nil
}

func ValidateBalance(p model.Plan) error {
	type counts struct{ t, c int }
	by := map[string]counts{}
	for _, a := range p.Assignments {
		x := by[a.Stratum]
		if a.Cohort == model.Treatment {
			x.t++
		} else if a.Cohort == model.Control {
			x.c++
		} else {
			return fmt.Errorf("unit %s has invalid cohort", a.UnitID)
		}
		by[a.Stratum] = x
	}
	for s, x := range by {
		if x.t == 0 || x.c == 0 {
			return fmt.Errorf("stratum %s lacks a cohort", s)
		}
	}
	return nil
}

func AssignmentMap(p model.Plan) map[string]model.Assignment {
	out := make(map[string]model.Assignment, len(p.Assignments))
	for _, a := range p.Assignments {
		out[a.UnitID] = a
	}
	return out
}

func ActivePerturbations(p model.Plan, t int64) []model.Perturbation {
	var out []model.Perturbation
	for _, x := range p.Perturbations {
		if t >= x.Start && t < x.End {
			out = append(out, x)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func OverlapGroups(p model.Plan) [][]string {
	var groups [][]string
	seen := map[string]bool{}
	for i, a := range p.Perturbations {
		if seen[a.ID] {
			continue
		}
		group := []string{a.ID}
		for j, b := range p.Perturbations {
			if i == j || seen[b.ID] {
				continue
			}
			if a.Start < b.End && b.Start < a.End {
				group = append(group, b.ID)
			}
		}
		if len(group) > 1 {
			sort.Strings(group)
			groups = append(groups, group)
			for _, id := range group {
				seen[id] = true
			}
		}
	}
	return groups
}

type Repository struct {
	mu      sync.RWMutex
	plans   map[string][]model.Plan
	request map[string]reservation
}
type reservation struct {
	PlanID string
	Digest string
}

func NewRepository() *Repository {
	return &Repository{plans: map[string][]model.Plan{}, request: map[string]reservation{}}
}

func (r *Repository) Create(requestID string, p model.Plan) (model.Plan, error) {
	if requestID == "" {
		return model.Plan{}, errors.New("request id is required")
	}
	digest, _ := model.CanonicalDigest(p)
	r.mu.Lock()
	defer r.mu.Unlock()
	if old, ok := r.request[requestID]; ok {
		if old.PlanID != p.ID || old.Digest != digest {
			return model.Plan{}, errors.New("request id conflicts with a different plan")
		}
		versions := r.plans[p.ID]
		return versions[len(versions)-1], nil
	}
	if _, ok := r.plans[p.ID]; ok {
		return model.Plan{}, fmt.Errorf("plan %s already exists", p.ID)
	}
	r.plans[p.ID] = []model.Plan{p}
	r.request[requestID] = reservation{p.ID, digest}
	return p, nil
}

func (r *Repository) Get(id string, revision int64) (model.Plan, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	v := r.plans[id]
	if len(v) == 0 {
		return model.Plan{}, false
	}
	if revision == 0 {
		return v[len(v)-1], true
	}
	for _, p := range v {
		if p.Revision == revision {
			return p, true
		}
	}
	return model.Plan{}, false
}

func (r *Repository) Transition(id string, from, to model.PlanState, at int64) (model.Plan, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	v := r.plans[id]
	if len(v) == 0 {
		return model.Plan{}, fmt.Errorf("unknown plan %s", id)
	}
	cur := v[len(v)-1]
	if cur.State != from {
		return model.Plan{}, fmt.Errorf("plan %s is %s not %s", id, cur.State, from)
	}
	allowed := map[model.PlanState]map[model.PlanState]bool{model.PlanScheduled: {model.PlanRunning: true, model.PlanCancelled: true}, model.PlanRunning: {model.PlanSealed: true, model.PlanCancelled: true}}
	if !allowed[from][to] {
		return model.Plan{}, fmt.Errorf("invalid transition %s -> %s", from, to)
	}
	if to == model.PlanRunning && at < cur.Start {
		return model.Plan{}, errors.New("cannot start before plan window")
	}
	cur.Revision++
	cur.State = to
	v = append(v, cur)
	r.plans[id] = v
	return cur, nil
}

func (r *Repository) AmendScheduled(id string, expected int64, mutate func(*model.Plan) error) (model.Plan, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	v := r.plans[id]
	if len(v) == 0 {
		return model.Plan{}, fmt.Errorf("unknown plan %s", id)
	}
	cur := v[len(v)-1]
	if cur.Revision != expected {
		return model.Plan{}, fmt.Errorf("revision conflict: have %d want %d", cur.Revision, expected)
	}
	if cur.State != model.PlanScheduled {
		return model.Plan{}, errors.New("only scheduled plans can be amended")
	}
	next := cur
	next.Assignments = append([]model.Assignment(nil), cur.Assignments...)
	next.Perturbations = append([]model.Perturbation(nil), cur.Perturbations...)
	if err := mutate(&next); err != nil {
		return model.Plan{}, err
	}
	next.Revision++
	v = append(v, next)
	r.plans[id] = v
	return next, nil
}

func (r *Repository) List() []model.Plan {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]model.Plan, 0, len(r.plans))
	for _, v := range r.plans {
		out = append(out, v[len(v)-1])
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
