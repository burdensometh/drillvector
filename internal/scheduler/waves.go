package scheduler

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"

	"drillvector/internal/model"
	"drillvector/internal/observe"
)

// WaveRollout is one resolved wave's data-plane execution: a perturbation
// interval applied only to the wave's actually executed units.
type WaveRollout struct {
	WaveID       string
	Perturbation model.Perturbation
	Units        []string
}

// WaveConfig configures the deterministic wave evidence generator.
type WaveConfig struct {
	Tick          int64
	Ticks         int
	Start         int64
	Seed          int64
	Profiles      map[string]Profile
	RetryFailures bool
	MaxAttempts   int
	// ControlUnits are units that emit baseline traffic but never belong to a
	// wave rollout (permanent controls).
	ControlUnits []string
}

// WaveSimulator generates request evidence for a gradual multi-wave rollout on
// the units of one service. Unlike Simulator it applies each wave perturbation
// only to that wave's executed unit set and only inside the wave's actual
// [Start,End) interval (an aborted wave therefore stops at its abort boundary
// and never touches units the abort never reached).
type WaveSimulator struct {
	Store    *observe.Store
	Config   WaveConfig
	Rollouts []WaveRollout
}

func (s *WaveSimulator) Validate() error {
	if s.Store == nil {
		return errors.New("evidence store is required")
	}
	if s.Config.Tick <= 0 || s.Config.Ticks <= 0 {
		return errors.New("positive tick and ticks are required")
	}
	if s.Config.MaxAttempts <= 0 {
		s.Config.MaxAttempts = 2
	}
	if len(s.Rollouts) == 0 {
		return errors.New("at least one wave rollout is required")
	}
	for _, r := range s.Rollouts {
		if err := model.ValidatePerturbation(r.Perturbation); err != nil {
			return fmt.Errorf("wave %s: %w", r.WaveID, err)
		}
		if len(r.Units) == 0 {
			return fmt.Errorf("wave %s has no executed units", r.WaveID)
		}
	}
	return nil
}

// activeWaveAt returns the rollout (and perturbation effect) active for unit
// at time t. A unit belongs to at most one rollout in the canonical scenario.
func (s *WaveSimulator) activeWaveAt(unit string, t int64) (WaveRollout, bool) {
	for _, r := range s.Rollouts {
		if t < r.Perturbation.Start || t >= r.Perturbation.End {
			continue
		}
		for _, u := range r.Units {
			if u == unit {
				return r, true
			}
		}
	}
	return WaveRollout{}, false
}

// Run generates evidence deterministically and appends it to the store.
func (s *WaveSimulator) Run() (RunResult, error) {
	if err := s.Validate(); err != nil {
		return RunResult{}, err
	}
	// Unit registry is the union of rollout units plus any control units that
	// should still emit baseline traffic. Callers supply ControlUnits.
	units := append([]string(nil), s.Config.ControlUnits...)
	seen := map[string]bool{}
	for _, u := range units {
		seen[u] = true
	}
	for _, r := range s.Rollouts {
		for _, u := range r.Units {
			if !seen[u] {
				seen[u] = true
				units = append(units, u)
			}
		}
	}
	sort.Strings(units)
	result := RunResult{}
	seqBySource := map[string]uint64{}
	for tick := 0; tick < s.Config.Ticks; tick++ {
		now := s.Config.Start + int64(tick)*s.Config.Tick
		for _, unit := range units {
			service := stringsBefore(unit, "-")
			profile, ok := s.Config.Profiles[service]
			if !ok {
				// Wave units are named with the service prefix; fall back to
				// the single target profile configured under "payment".
				profile, ok = s.Config.Profiles["payment"]
				if !ok {
					return result, fmt.Errorf("no profile for unit %s", unit)
				}
				service = "payment"
			}
			rollout, active := s.activeWaveAt(unit, now)
			latAdd, errAdd, down, pid := 0.0, 0.0, false, ""
			waveID := ""
			if active {
				latAdd, errAdd, down, pid = perturbEffect([]model.Perturbation{rollout.Perturbation}, service)
				waveID = rollout.WaveID
			}
			for n := 0; n < profile.RequestsPerTick; n++ {
				logical := fmt.Sprintf("%s-%04d-%03d", unit, tick, n)
				attempts := 1
				if s.Config.RetryFailures {
					attempts = s.Config.MaxAttempts
				}
				for attempt := 1; attempt <= attempts; attempt++ {
					r := rand.New(rand.NewSource(seedFor(s.Config.Seed, logical, fmt.Sprint(attempt))))
					lat := profile.BaseLatencyMS + (r.Float64()*2-1)*profile.JitterMS + latAdd
					if lat < 0 {
						lat = 0
					}
					success := !down && r.Float64() >= minFloat(1, profile.ErrorRate+errAdd)
					source := "sim-" + service
					seqBySource[source]++
					eventTime := now + int64(float64(s.Config.Tick)*float64(n)/float64(profile.RequestsPerTick))
					id := fmt.Sprintf("%s-a%d", logical, attempt)
					attrs := map[string]string{"wave_id": waveID, "unit": unit}
					if active {
						attrs["wave"] = waveID
					}
					e := model.Evidence{
						ID: id, Source: source, Sequence: seqBySource[source],
						ObservedAt: now + int64(attempt), EventTime: eventTime,
						Kind: model.RequestEvidence, ServiceID: service, UnitID: unit,
						LogicalRequest: logical, Attempt: attempt, Metric: "latency_ms",
						Value: lat, Success: success, PerturbationID: pid, Attributes: attrs,
					}
					result.Generated++
					receipt, err := s.Store.Append(e)
					if err != nil {
						return result, err
					}
					if receipt.Duplicate {
						result.Duplicates++
					} else {
						result.Accepted++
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

func minFloat(a, b float64) float64 {
	if a < b {
		return a
	}
	return b
}
