package matching

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"drillvector/internal/model"
	"drillvector/internal/planner"
)

type Covariate struct {
	UnitID    string            `json:"unit_id"`
	ServiceID string            `json:"service_id"`
	Zone      string            `json:"zone"`
	Class     string            `json:"class"`
	Baseline  float64           `json:"baseline"`
	Traffic   float64           `json:"traffic"`
	Labels    map[string]string `json:"labels,omitempty"`
}
type Pair struct {
	Treatment  string             `json:"treatment"`
	Control    string             `json:"control"`
	Distance   float64            `json:"distance"`
	Stratum    string             `json:"stratum"`
	Components map[string]float64 `json:"components"`
}
type Weights struct {
	Baseline      float64
	Traffic       float64
	ZoneMismatch  float64
	ClassMismatch float64
	LabelMismatch float64
}

func DefaultWeights() Weights {
	return Weights{Baseline: 1, Traffic: .5, ZoneMismatch: 4, ClassMismatch: 8, LabelMismatch: 1}
}

func distance(a, b Covariate, w Weights) (float64, map[string]float64) {
	components := map[string]float64{}
	denom := math.Max(1, math.Max(math.Abs(a.Baseline), math.Abs(b.Baseline)))
	components["baseline"] = math.Abs(a.Baseline-b.Baseline) / denom * w.Baseline
	td := math.Max(1, math.Max(math.Abs(a.Traffic), math.Abs(b.Traffic)))
	components["traffic"] = math.Abs(a.Traffic-b.Traffic) / td * w.Traffic
	if a.Zone != b.Zone {
		components["zone"] = w.ZoneMismatch
	}
	if a.Class != b.Class {
		components["class"] = w.ClassMismatch
	}
	keys := map[string]bool{}
	for k := range a.Labels {
		keys[k] = true
	}
	for k := range b.Labels {
		keys[k] = true
	}
	for k := range keys {
		if a.Labels[k] != b.Labels[k] {
			components["labels"] += w.LabelMismatch
		}
	}
	sum := 0.0
	for _, v := range components {
		sum += v
	}
	return sum, components
}

func PairAssignments(plan model.Plan, covariates []Covariate, w Weights, maxDistance float64) ([]Pair, error) {
	if len(covariates) == 0 {
		return nil, errors.New("covariates are required")
	}
	assign := planner.AssignmentMap(plan)
	byID := map[string]Covariate{}
	for _, c := range covariates {
		if c.UnitID == "" {
			return nil, errors.New("covariate unit id is required")
		}
		if _, ok := byID[c.UnitID]; ok {
			return nil, fmt.Errorf("duplicate covariate %s", c.UnitID)
		}
		byID[c.UnitID] = c
	}
	var treatment, control []Covariate
	for unit, a := range assign {
		c, ok := byID[unit]
		if !ok {
			return nil, fmt.Errorf("missing covariates for %s", unit)
		}
		if a.Cohort == model.Treatment {
			treatment = append(treatment, c)
		} else {
			control = append(control, c)
		}
	}
	sort.Slice(treatment, func(i, j int) bool { return treatment[i].UnitID < treatment[j].UnitID })
	available := map[string]bool{}
	for _, c := range control {
		available[c.UnitID] = true
	}
	var out []Pair
	for _, t := range treatment {
		best := ""
		bestD := math.Inf(1)
		var bestParts map[string]float64
		for _, c := range control {
			if !available[c.UnitID] || c.ServiceID != t.ServiceID {
				continue
			}
			d, parts := distance(t, c, w)
			if d < bestD || (d == bestD && c.UnitID < best) {
				best = c.UnitID
				bestD = d
				bestParts = parts
			}
		}
		if best == "" {
			return nil, fmt.Errorf("no control remains for %s", t.UnitID)
		}
		if maxDistance > 0 && bestD > maxDistance {
			return nil, fmt.Errorf("closest control for %s has distance %.4f", t.UnitID, bestD)
		}
		available[best] = false
		a := assign[t.UnitID]
		out = append(out, Pair{Treatment: t.UnitID, Control: best, Distance: bestD, Stratum: a.Stratum, Components: bestParts})
	}
	return out, nil
}

func ValidatePairs(pairs []Pair, plan model.Plan) error {
	assign := planner.AssignmentMap(plan)
	seenT, seenC := map[string]bool{}, map[string]bool{}
	for _, p := range pairs {
		if seenT[p.Treatment] || seenC[p.Control] {
			return errors.New("unit appears in multiple pairs")
		}
		seenT[p.Treatment] = true
		seenC[p.Control] = true
		if assign[p.Treatment].Cohort != model.Treatment || assign[p.Control].Cohort != model.Control {
			return fmt.Errorf("pair %s/%s has wrong cohorts", p.Treatment, p.Control)
		}
		if strings.SplitN(assign[p.Treatment].Stratum, "/", 2)[0] != strings.SplitN(assign[p.Control].Stratum, "/", 2)[0] {
			return fmt.Errorf("pair %s/%s crosses services", p.Treatment, p.Control)
		}
	}
	return nil
}

func PairWeights(pairs []Pair) map[string]float64 {
	out := map[string]float64{}
	for _, p := range pairs {
		w := 1 / (1 + p.Distance)
		out[p.Treatment] = w
		out[p.Control] = w
	}
	return out
}
