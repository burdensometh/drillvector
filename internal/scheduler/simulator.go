package scheduler

import (
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand"
	"sort"
	"sync"

	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/planner"
	"drillvector/internal/topology"
)

type Profile struct {
	BaseLatencyMS   float64
	JitterMS        float64
	ErrorRate       float64
	RequestsPerTick int
}
type Config struct {
	Tick          int64
	Ticks         int
	Seed          int64
	Profiles      map[string]Profile
	RetryFailures bool
	MaxAttempts   int
}
type Faults struct {
	mu          sync.Mutex
	DropReceipt map[string]bool
	StopAfter   int
	ClockOffset map[string]int64
	FailSource  map[string]bool
	appendCount int
}

func (f *Faults) before(e model.Evidence) error {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.appendCount++
	if f.StopAfter > 0 && f.appendCount > f.StopAfter {
		return errors.New("simulated scheduler interruption")
	}
	if f.FailSource[e.Source] {
		return fmt.Errorf("simulated source failure: %s", e.Source)
	}
	return nil
}
func (f *Faults) offset(source string) int64 {
	if f == nil {
		return 0
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.ClockOffset[source]
}
func (f *Faults) lose(id string) bool {
	if f == nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.DropReceipt[id] {
		delete(f.DropReceipt, id)
		return true
	}
	return false
}

type Simulator struct {
	Graph  *topology.Graph
	Plan   model.Plan
	Store  *observe.Store
	Config Config
	Faults *Faults
}
type RunResult struct {
	Generated    int `json:"generated"`
	Accepted     int `json:"accepted"`
	Duplicates   int `json:"duplicates"`
	LostReceipts int `json:"lost_receipts"`
	Retries      int `json:"retries"`
	LastTick     int `json:"last_tick"`
}

func (s *Simulator) Validate() error {
	if s.Graph == nil || s.Store == nil {
		return errors.New("graph and store are required")
	}
	if s.Plan.TopologyRevision != s.Graph.Revision() {
		return errors.New("plan topology mismatch")
	}
	if s.Config.Tick <= 0 || s.Config.Ticks <= 0 {
		return errors.New("positive tick and ticks are required")
	}
	if s.Config.MaxAttempts <= 0 {
		s.Config.MaxAttempts = 2
	}
	for _, svc := range s.Graph.Services() {
		p, ok := s.Config.Profiles[svc.ID]
		if !ok {
			return fmt.Errorf("no profile for %s", svc.ID)
		}
		if p.BaseLatencyMS < 0 || p.JitterMS < 0 || p.ErrorRate < 0 || p.ErrorRate > 1 || p.RequestsPerTick < 1 {
			return fmt.Errorf("invalid profile for %s", svc.ID)
		}
	}
	return nil
}

func seedFor(base int64, parts ...string) int64 {
	h := fnv.New64a()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return int64(h.Sum64()) ^ base
}

func perturbEffect(active []model.Perturbation, service string) (latency float64, errorAdd float64, down bool, id string) {
	for _, p := range active {
		if p.ServiceID != service {
			continue
		}
		id = p.ID
		switch p.Kind {
		case model.Latency:
			latency += p.Magnitude
		case model.ErrorRate:
			errorAdd += p.Magnitude
		case model.Unavailable:
			down = true
		}
	}
	return
}

func (s *Simulator) Run() (RunResult, error) {
	if err := s.Validate(); err != nil {
		return RunResult{}, err
	}
	assign := planner.AssignmentMap(s.Plan)
	units := make([]string, 0, len(assign))
	for id := range assign {
		units = append(units, id)
	}
	sort.Strings(units)
	result := RunResult{}
	seqBySource := map[string]uint64{}
	for tick := 0; tick < s.Config.Ticks; tick++ {
		now := s.Plan.Start + int64(tick)*s.Config.Tick
		if now >= s.Plan.End {
			break
		}
		active := planner.ActivePerturbations(s.Plan, now)
		for _, unit := range units {
			a := assign[unit]
			service := stringsBefore(a.Stratum, "/")
			profile := s.Config.Profiles[service]
			unitActive := active
			if a.Cohort == model.Control {
				unitActive = nil
			}
			for n := 0; n < profile.RequestsPerTick; n++ {
				logical := fmt.Sprintf("%s-%04d-%03d", unit, tick, n)
				attempts := 1
				if s.Config.RetryFailures {
					attempts = s.Config.MaxAttempts
				}
				for attempt := 1; attempt <= attempts; attempt++ {
					r := rand.New(rand.NewSource(seedFor(s.Config.Seed, logical, fmt.Sprint(attempt))))
					latAdd, errAdd, down, pid := perturbEffect(unitActive, service)
					lat := profile.BaseLatencyMS + (r.Float64()*2-1)*profile.JitterMS + latAdd
					if lat < 0 {
						lat = 0
					}
					success := !down && r.Float64() >= math.Min(1, profile.ErrorRate+errAdd)
					source := "sim-" + service
					seqBySource[source]++
					eventTime := now + int64(float64(s.Config.Tick)*float64(n)/float64(profile.RequestsPerTick)) + s.Faults.offset(source)
					id := fmt.Sprintf("%s-a%d", logical, attempt)
					e := model.Evidence{ID: id, Source: source, Sequence: seqBySource[source], ObservedAt: now + int64(attempt), EventTime: eventTime, Kind: model.RequestEvidence, ServiceID: service, UnitID: unit, LogicalRequest: logical, Attempt: attempt, Metric: s.Plan.Metric, Value: lat, Success: success, PerturbationID: pid, Attributes: map[string]string{"cohort": string(a.Cohort), "stratum": a.Stratum}}
					result.Generated++
					if err := s.Faults.before(e); err != nil {
						return result, err
					}
					receipt, err := s.Store.Append(e)
					if err != nil {
						return result, err
					}
					if receipt.Duplicate {
						result.Duplicates++
					} else {
						result.Accepted++
					}
					if s.Faults.lose(id) {
						result.LostReceipts++
						_, err = s.Store.Append(e)
						if err != nil {
							return result, err
						}
						result.Duplicates++
					}
					if success || !s.Config.RetryFailures {
						break
					}
					if attempt < attempts {
						result.Retries++
					}
				}
			}
		}
		result.LastTick = tick
	}
	return result, nil
}

func stringsBefore(v, sep string) string {
	for i := 0; i+len(sep) <= len(v); i++ {
		if v[i:i+len(sep)] == sep {
			return v[:i]
		}
	}
	return v
}

// ExpectedNoFault computes the deterministic reference mean for a profile.
func ExpectedNoFault(p Profile) float64 { return p.BaseLatencyMS }
