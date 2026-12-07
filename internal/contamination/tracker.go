package contamination

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"drillvector/internal/intervals"
	"drillvector/internal/model"
	"drillvector/internal/planner"
	"drillvector/internal/topology"
)

type Exposure struct {
	UnitID         string       `json:"unit_id"`
	ServiceID      string       `json:"service_id"`
	PerturbationID string       `json:"perturbation_id"`
	Window         model.Window `json:"window"`
	Probability    float64      `json:"probability"`
	Direct         bool         `json:"direct"`
	EvidenceIDs    []string     `json:"evidence_ids,omitempty"`
}
type Decision struct {
	UnitID          string         `json:"unit_id"`
	Usable          bool           `json:"usable"`
	Reason          string         `json:"reason,omitempty"`
	Overlaps        []model.Window `json:"overlaps,omitempty"`
	Perturbations   []string       `json:"perturbations,omitempty"`
	MaximumExposure float64        `json:"maximum_exposure"`
}
type Policy struct {
	MinimumProbability    float64
	RejectAnyOverlap      bool
	AllowSamePerturbation bool
	RequireEvidence       bool
}
type Tracker struct{ Graph *topology.Graph }

func (t *Tracker) Derive(plan model.Plan, snapshot model.EvidenceSnapshot) ([]Exposure, error) {
	if t.Graph == nil {
		return nil, errors.New("graph is required")
	}
	if plan.TopologyRevision != t.Graph.Revision() {
		return nil, errors.New("topology revision mismatch")
	}
	assign := planner.AssignmentMap(plan)
	byUnit := map[string][]model.Evidence{}
	for _, e := range snapshot.Events {
		if _, ok := assign[e.UnitID]; ok {
			byUnit[e.UnitID] = append(byUnit[e.UnitID], e)
		}
	}
	// Every unit shares the same perturbation targets, so the fixed points
	// are solved once as a batch and reused across units; cached per revision
	// for repeat Derive calls.
	targets := make([]string, 0, len(plan.Perturbations))
	for _, p := range plan.Perturbations {
		targets = append(targets, p.ServiceID)
	}
	exposureByTarget, err := t.Graph.ExposureBatch(targets, 1e-9, 500)
	if err != nil {
		return nil, err
	}
	var out []Exposure
	for unit, a := range assign {
		service := strings.SplitN(a.Stratum, "/", 2)[0]
		for pi, p := range plan.Perturbations {
			prob := exposureByTarget[pi][service]
			direct := service == p.ServiceID
			if prob == 0 && !direct {
				continue
			}
			x := Exposure{UnitID: unit, ServiceID: service, PerturbationID: p.ID, Window: model.Window{Start: p.Start, End: p.End}, Probability: prob, Direct: direct}
			for _, e := range byUnit[unit] {
				if x.Window.Contains(e.EventTime) && (e.PerturbationID == p.ID || e.ServiceID == p.ServiceID) {
					x.EvidenceIDs = append(x.EvidenceIDs, e.ID)
				}
			}
			sort.Strings(x.EvidenceIDs)
			out = append(out, x)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].UnitID != out[j].UnitID {
			return out[i].UnitID < out[j].UnitID
		}
		return out[i].PerturbationID < out[j].PerturbationID
	})
	return out, nil
}

func Evaluate(exposures []Exposure, policy Policy) map[string]Decision {
	by := map[string][]Exposure{}
	for _, x := range exposures {
		by[x.UnitID] = append(by[x.UnitID], x)
	}
	result := map[string]Decision{}
	for unit, xs := range by {
		d := Decision{UnitID: unit, Usable: true}
		var tagged []intervals.Tagged
		ids := map[string]bool{}
		for _, x := range xs {
			if x.Probability < policy.MinimumProbability {
				continue
			}
			if policy.RequireEvidence && len(x.EvidenceIDs) == 0 {
				continue
			}
			tagged = append(tagged, intervals.Tagged{Window: x.Window, Tags: []string{x.PerturbationID}, Weight: x.Probability})
			ids[x.PerturbationID] = true
			if x.Probability > d.MaximumExposure {
				d.MaximumExposure = x.Probability
			}
		}
		parts, _ := intervals.Partition(tagged)
		for _, p := range parts {
			if len(p.Tags) > 1 {
				d.Overlaps = append(d.Overlaps, p.Window)
			}
		}
		for id := range ids {
			d.Perturbations = append(d.Perturbations, id)
		}
		sort.Strings(d.Perturbations)
		if len(d.Overlaps) > 0 && policy.RejectAnyOverlap {
			d.Usable = false
			d.Reason = "multiple perturbations overlap the unit exposure window"
		}
		if !policy.AllowSamePerturbation && len(d.Perturbations) > 1 && !policy.RejectAnyOverlap {
			d.Usable = false
			d.Reason = "unit is exposed to more than one perturbation"
		}
		result[unit] = d
	}
	return result
}

func ValidateDisjoint(decisions map[string]Decision, assignments []model.Assignment) error {
	for _, a := range assignments {
		d, ok := decisions[a.UnitID]
		if !ok {
			continue
		}
		if !d.Usable && a.Cohort == model.Control {
			return fmt.Errorf("control unit %s is contaminated: %s", a.UnitID, d.Reason)
		}
	}
	return nil
}

func Summarize(decisions map[string]Decision) map[string]int {
	out := map[string]int{"usable": 0, "excluded": 0, "overlap_windows": 0}
	for _, d := range decisions {
		if d.Usable {
			out["usable"]++
		} else {
			out["excluded"]++
		}
		out["overlap_windows"] += len(d.Overlaps)
	}
	return out
}
