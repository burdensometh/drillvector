package diagnostic

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"drillvector/internal/model"
	"drillvector/internal/planner"
	"drillvector/internal/stats"
	"drillvector/internal/topology"
)

type Symptom struct {
	Code        string       `json:"code"`
	ServiceID   string       `json:"service_id,omitempty"`
	UnitID      string       `json:"unit_id,omitempty"`
	Window      model.Window `json:"window"`
	Observed    float64      `json:"observed"`
	Expected    float64      `json:"expected"`
	Message     string       `json:"message"`
	EvidenceIDs []string     `json:"evidence_ids,omitempty"`
}
type Hypothesis struct {
	ID           string   `json:"id"`
	Title        string   `json:"title"`
	Score        float64  `json:"score"`
	Explains     []string `json:"explains"`
	Contradicts  []string `json:"contradicts"`
	Services     []string `json:"services"`
	NextEvidence string   `json:"next_evidence"`
}
type Report struct {
	PlanID             string       `json:"plan_id"`
	EvidenceGeneration int64        `json:"evidence_generation"`
	Symptoms           []Symptom    `json:"symptoms"`
	Hypotheses         []Hypothesis `json:"hypotheses"`
	Digest             string       `json:"digest"`
}
type Analyzer struct {
	Graph      *topology.Graph
	ZThreshold float64
}

func (a *Analyzer) Detect(plan model.Plan, snapshot model.EvidenceSnapshot, baseline, current model.Window) ([]Symptom, error) {
	if a.Graph == nil {
		return nil, errors.New("graph is required")
	}
	if !baseline.Valid() || !current.Valid() || baseline.Overlaps(current) {
		return nil, errors.New("diagnostic windows must be valid and disjoint")
	}
	if a.ZThreshold == 0 {
		a.ZThreshold = 3
	}
	assign := planner.AssignmentMap(plan)
	type samples struct {
		base, now []float64
		ids       []string
	}
	by := map[string]*samples{}
	for _, e := range snapshot.Events {
		if e.Kind != model.RequestEvidence || e.Metric != plan.Metric {
			continue
		}
		if _, ok := assign[e.UnitID]; !ok {
			continue
		}
		key := e.ServiceID + "\x00" + e.UnitID
		x := by[key]
		if x == nil {
			x = &samples{}
			by[key] = x
		}
		if baseline.Contains(e.EventTime) {
			x.base = append(x.base, e.Value)
		} else if current.Contains(e.EventTime) {
			x.now = append(x.now, e.Value)
			x.ids = append(x.ids, e.ID)
		}
	}
	var out []Symptom
	for key, x := range by {
		if len(x.base) < 2 || len(x.now) == 0 {
			continue
		}
		mean, err := stats.Mean(x.base)
		if err != nil {
			return nil, err
		}
		variance, err := stats.Variance(x.base)
		if err != nil {
			return nil, err
		}
		observed, _ := stats.Mean(x.now)
		sd := math.Sqrt(variance)
		z := 0.0
		if sd == 0 {
			if observed != mean {
				z = math.Inf(1)
			}
		} else {
			z = (observed - mean) / sd
		}
		if math.Abs(z) >= a.ZThreshold {
			parts := strings.SplitN(key, "\x00", 2)
			ids := append([]string(nil), x.ids...)
			sort.Strings(ids)
			out = append(out, Symptom{Code: "METRIC_SHIFT", ServiceID: parts[0], UnitID: parts[1], Window: current, Observed: observed, Expected: mean, Message: fmt.Sprintf("mean shifted by %.3f baseline standard deviations", z), EvidenceIDs: ids})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ServiceID != out[j].ServiceID {
			return out[i].ServiceID < out[j].ServiceID
		}
		return out[i].UnitID < out[j].UnitID
	})
	return out, nil
}

func (a *Analyzer) Rank(plan model.Plan, symptoms []Symptom) ([]Hypothesis, error) {
	if a.Graph == nil {
		return nil, errors.New("graph is required")
	}
	if len(symptoms) == 0 {
		return nil, nil
	}
	byService := map[string][]Symptom{}
	for _, s := range symptoms {
		byService[s.ServiceID] = append(byService[s.ServiceID], s)
	}
	candidates := map[string]*Hypothesis{}
	for service, ss := range byService {
		direct := &Hypothesis{ID: "local-" + service, Title: "local behavior changed at " + service, Score: float64(len(ss)) * 2, Services: []string{service}, NextEvidence: "compare the service-local metric with a dependency-neutral request"}
		for _, s := range ss {
			direct.Explains = append(direct.Explains, symptomID(s))
		}
		candidates[direct.ID] = direct
		for _, edge := range a.Graph.Downstream(service) {
			id := "downstream-" + edge.To
			h := candidates[id]
			if h == nil {
				h = &Hypothesis{ID: id, Title: "downstream dependency " + edge.To + " changed", Services: []string{edge.To}, NextEvidence: "compare callers that do and do not traverse the dependency"}
				candidates[id] = h
			}
			h.Score += float64(len(ss)) * edge.Weight
			for _, s := range ss {
				h.Explains = appendUnique(h.Explains, symptomID(s))
			}
		}
		for _, edge := range a.Graph.Upstream(service) {
			id := "upstream-" + edge.From
			h := candidates[id]
			if h == nil {
				h = &Hypothesis{ID: id, Title: "upstream traffic mix from " + edge.From + " changed", Services: []string{edge.From}, NextEvidence: "recompute assignment weights using the frozen topology revision"}
				candidates[id] = h
			}
			h.Score += float64(len(ss)) * edge.Weight * .5
			for _, s := range ss {
				h.Explains = appendUnique(h.Explains, symptomID(s))
			}
		}
	}
	targets := make([]string, 0, len(plan.Perturbations))
	for _, p := range plan.Perturbations {
		targets = append(targets, p.ServiceID)
	}
	exposures, err := a.Graph.ExposureBatch(targets, 1e-9, 500)
	if err != nil {
		return nil, err
	}
	for pi, p := range plan.Perturbations {
		id := "perturbation-" + p.ID
		h := &Hypothesis{ID: id, Title: "planned perturbation " + p.ID + " explains exposed services", Services: []string{p.ServiceID}, NextEvidence: "compare event times with the perturbation receipt interval"}
		exposure := exposures[pi]
		for _, s := range symptoms {
			if exposure[s.ServiceID] > 0 || s.ServiceID == p.ServiceID {
				h.Score += 1 + exposure[s.ServiceID]
				h.Explains = appendUnique(h.Explains, symptomID(s))
			} else {
				h.Contradicts = appendUnique(h.Contradicts, symptomID(s))
			}
		}
		candidates[id] = h
	}
	out := make([]Hypothesis, 0, len(candidates))
	for _, h := range candidates {
		sort.Strings(h.Explains)
		sort.Strings(h.Contradicts)
		sort.Strings(h.Services)
		h.Score -= float64(len(h.Contradicts)) * .25
		out = append(out, *h)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func (a *Analyzer) Analyze(plan model.Plan, snapshot model.EvidenceSnapshot, baseline, current model.Window) (Report, error) {
	symptoms, err := a.Detect(plan, snapshot, baseline, current)
	if err != nil {
		return Report{}, err
	}
	hypotheses, err := a.Rank(plan, symptoms)
	if err != nil {
		return Report{}, err
	}
	r := Report{PlanID: plan.ID, EvidenceGeneration: snapshot.Generation, Symptoms: symptoms, Hypotheses: hypotheses}
	r.Digest, _ = model.CanonicalDigest(r)
	return r, nil
}

func symptomID(s Symptom) string { return s.Code + ":" + s.ServiceID + ":" + s.UnitID }
func appendUnique(in []string, v string) []string {
	for _, x := range in {
		if x == v {
			return in
		}
	}
	return append(in, v)
}

func Compare(a, b Report) map[string][]string {
	oldSymptoms, oldHypotheses := map[string]bool{}, map[string]bool{}
	for _, x := range a.Symptoms {
		oldSymptoms[symptomID(x)] = true
	}
	for _, x := range a.Hypotheses {
		oldHypotheses[x.ID] = true
	}
	out := map[string][]string{"new_symptoms": {}, "resolved_symptoms": {}, "new_hypotheses": {}, "removed_hypotheses": {}}
	currentSymptoms, currentHypotheses := map[string]bool{}, map[string]bool{}
	for _, x := range b.Symptoms {
		id := symptomID(x)
		currentSymptoms[id] = true
		if !oldSymptoms[id] {
			out["new_symptoms"] = append(out["new_symptoms"], id)
		}
	}
	for id := range oldSymptoms {
		if !currentSymptoms[id] {
			out["resolved_symptoms"] = append(out["resolved_symptoms"], id)
		}
	}
	for _, x := range b.Hypotheses {
		currentHypotheses[x.ID] = true
		if !oldHypotheses[x.ID] {
			out["new_hypotheses"] = append(out["new_hypotheses"], x.ID)
		}
	}
	for id := range oldHypotheses {
		if !currentHypotheses[id] {
			out["removed_hypotheses"] = append(out["removed_hypotheses"], id)
		}
	}
	for _, v := range out {
		sort.Strings(v)
	}
	return out
}
