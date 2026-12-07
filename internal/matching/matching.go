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

// Covariate is the frozen candidate record used to choose a control for a
// treatment unit.
type Covariate = model.Covariate

// Pair is one treatment unit and the single control unit selected for it.
type Pair = model.Pair

// Weights is the distance metric. A published pairing pins this value.
type Weights = model.MatchWeights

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

// UnsatisfiableError reports treatment units that cannot be simultaneously
// matched to distinct eligible controls. Units is a Hall-violating subset:
// no complete pairing can satisfy all of them at once.
type UnsatisfiableError struct {
	Units  []string `json:"units"`
	Detail string   `json:"detail"`
}

func (e *UnsatisfiableError) Error() string {
	if e.Detail != "" {
		return fmt.Sprintf("no complete one-to-one pairing: %s (%s)", strings.Join(e.Units, ", "), e.Detail)
	}
	return fmt.Sprintf("no complete one-to-one pairing: cannot simultaneously satisfy %s", strings.Join(e.Units, ", "))
}

// Result is the outcome of solving the pairing for a set of candidates.
// Complete is false when Unsatisfiable is non-empty; Pairs then holds the
// maximum-cardinality partial assignment (sorted by treatment unit id).
type Result struct {
	Pairs         []Pair
	Unsatisfiable []string
	Complete      bool
}

// Solve finds a complete maximum-cardinality one-to-one pairing from the
// eligible same-service candidates. Each treatment prefers its closest
// eligible control (ties broken by control unit id), and augmenting paths
// reroute earlier choices when a later treatment needs a contested control.
// When no complete pairing exists it returns the maximum partial pairing plus
// a Hall-violating set of unsatisfiable treatment units.
func Solve(plan model.Plan, covariates []Covariate, w Weights, maxDistance float64) (Result, error) {
	if len(covariates) == 0 {
		return Result{}, errors.New("covariates are required")
	}
	assign := planner.AssignmentMap(plan)
	byID := map[string]Covariate{}
	for _, c := range covariates {
		if c.UnitID == "" {
			return Result{}, errors.New("covariate unit id is required")
		}
		if _, ok := byID[c.UnitID]; ok {
			return Result{}, fmt.Errorf("duplicate covariate %s", c.UnitID)
		}
		byID[c.UnitID] = c
	}
	var treatments, controls []Covariate
	for unit, a := range assign {
		c, ok := byID[unit]
		if !ok {
			return Result{}, fmt.Errorf("missing covariates for %s", unit)
		}
		if a.Cohort == model.Treatment {
			treatments = append(treatments, c)
		} else {
			controls = append(controls, c)
		}
	}
	sort.Slice(treatments, func(i, j int) bool { return treatments[i].UnitID < treatments[j].UnitID })
	sort.Slice(controls, func(i, j int) bool { return controls[i].UnitID < controls[j].UnitID })

	// Rank eligible controls per treatment by ascending distance, with a
	// deterministic tie-break on control unit id.
	nt, nc := len(treatments), len(controls)
	dist := make([][]float64, nt)
	prefs := make([][]int, nt)
	for i := 0; i < nt; i++ {
		dist[i] = make([]float64, nc)
		for j := range dist[i] {
			dist[i][j] = math.Inf(1)
		}
		for j, c := range controls {
			if c.ServiceID != treatments[i].ServiceID {
				continue
			}
			d, _ := distance(treatments[i], c, w)
			if maxDistance > 0 && d > maxDistance {
				continue
			}
			dist[i][j] = d
			prefs[i] = append(prefs[i], j)
		}
		sort.SliceStable(prefs[i], func(a, b int) bool {
			ja, jb := prefs[i][a], prefs[i][b]
			if dist[i][ja] != dist[i][jb] {
				return dist[i][ja] < dist[i][jb]
			}
			return controls[ja].UnitID < controls[jb].UnitID
		})
	}

	// Kuhn's augmenting-path algorithm: exact maximum-cardinality matching.
	matchT := make([]int, nt) // treatment -> control, -1 if unmatched
	matchC := make([]int, nc) // control -> treatment, -1 if unmatched
	for i := range matchT {
		matchT[i] = -1
	}
	for j := range matchC {
		matchC[j] = -1
	}
	var augment func(i int, visited []bool) bool
	augment = func(i int, visited []bool) bool {
		for _, j := range prefs[i] {
			if visited[j] {
				continue
			}
			visited[j] = true
			if matchC[j] == -1 || augment(matchC[j], visited) {
				matchT[i] = j
				matchC[j] = i
				return true
			}
		}
		return false
	}
	for i := 0; i < nt; i++ {
		augment(i, make([]bool, nc))
	}

	// Recover each treatment's final control without relying on stale state
	// from reroutes.
	finalControl := make([]int, nt)
	for i := range finalControl {
		finalControl[i] = -1
	}
	for j, i := range matchC {
		if i >= 0 {
			finalControl[i] = j
		}
	}

	out := Result{Complete: true}
	for i, t := range treatments {
		if finalControl[i] < 0 {
			out.Complete = false
			continue
		}
		c := controls[finalControl[i]]
		_, parts := distance(t, c, w)
		a := assign[t.UnitID]
		out.Pairs = append(out.Pairs, Pair{Treatment: t.UnitID, Control: c.UnitID, Distance: dist[i][finalControl[i]], Stratum: a.Stratum, Components: parts})
	}
	if !out.Complete {
		out.Unsatisfiable = hallViolator(treatments, controls, dist, finalControl)
		if len(out.Unsatisfiable) == 0 {
			// Defensive: report every unmatched treatment so the caller always
			// has actionable units.
			for i, t := range treatments {
				if finalControl[i] < 0 {
					out.Unsatisfiable = append(out.Unsatisfiable, t.UnitID)
				}
			}
		}
		sort.Strings(out.Unsatisfiable)
	}
	return out, nil
}

// hallViolator traces alternating paths from unmatched treatments. The
// reachable treatment set forms a Hall-violating subset: it has more
// treatment units than distinct eligible controls, so those units cannot all
// be satisfied simultaneously.
func hallViolator(treatments, controls []Covariate, dist [][]float64, matchControl []int) []string {
	nt, nc := len(treatments), len(controls)
	controlMatchedTo := make([]int, nc)
	for j := range controlMatchedTo {
		controlMatchedTo[j] = -1
	}
	for i := 0; i < nt; i++ {
		if matchControl[i] >= 0 {
			controlMatchedTo[matchControl[i]] = i
		}
	}
	seenT := make([]bool, nt)
	seenC := make([]bool, nc)
	queueT := []int{}
	for i := 0; i < nt; i++ {
		if matchControl[i] < 0 {
			seenT[i] = true
			queueT = append(queueT, i)
		}
	}
	for len(queueT) > 0 {
		i := queueT[0]
		queueT = queueT[1:]
		for j := 0; j < nc; j++ {
			if seenC[j] || math.IsInf(dist[i][j], 1) {
				continue
			}
			seenC[j] = true
			// Follow the matched edge back to its treatment, if any.
			if m := controlMatchedTo[j]; m >= 0 && !seenT[m] {
				seenT[m] = true
				queueT = append(queueT, m)
			}
		}
	}
	var units []string
	for i := 0; i < nt; i++ {
		if seenT[i] {
			units = append(units, treatments[i].UnitID)
		}
	}
	return units
}

// PairAssignments returns a complete one-to-one pairing or an error naming
// the units that cannot be simultaneously satisfied.
func PairAssignments(plan model.Plan, covariates []Covariate, w Weights, maxDistance float64) ([]Pair, error) {
	res, err := Solve(plan, covariates, w, maxDistance)
	if err != nil {
		return nil, err
	}
	if !res.Complete {
		return nil, &UnsatisfiableError{Units: res.Unsatisfiable, Detail: "eligible same-service controls are too few or too dissimilar"}
	}
	return res.Pairs, nil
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

// Publish freezes the distance metric, the covariate snapshot and the
// resulting complete pairing into an immutable record. Re-solving from the
// same inputs yields the same digest.
func Publish(plan model.Plan, covariates []Covariate, w Weights, maxDistance float64, createdAt int64) (model.Pairing, error) {
	cov, err := normalizeCovariates(covariates)
	if err != nil {
		return model.Pairing{}, err
	}
	res, err := Solve(plan, cov, w, maxDistance)
	if err != nil {
		return model.Pairing{}, err
	}
	if !res.Complete {
		return model.Pairing{}, &UnsatisfiableError{Units: res.Unsatisfiable, Detail: "eligible same-service controls are too few or too dissimilar"}
	}
	if err := ValidatePairs(res.Pairs, plan); err != nil {
		return model.Pairing{}, err
	}
	// Deep copy so callers cannot mutate the frozen snapshot.
	frozen := make([]Covariate, len(cov))
	for i, c := range cov {
		frozen[i] = copyCovariate(c)
	}
	pr := model.Pairing{PlanID: plan.ID, PlanRevision: plan.Revision, TopologyRevision: plan.TopologyRevision, Weights: w, MaxDistance: maxDistance, Covariates: frozen, Pairs: append([]Pair(nil), res.Pairs...), CreatedAt: createdAt}
	pr.Digest = ""
	d, err := model.CanonicalDigest(pr)
	if err != nil {
		return model.Pairing{}, err
	}
	pr.Digest = d
	return pr, nil
}

func normalizeCovariates(in []Covariate) ([]Covariate, error) {
	out := make([]Covariate, 0, len(in))
	seen := map[string]bool{}
	for _, c := range in {
		if c.UnitID == "" {
			return nil, errors.New("covariate unit id is required")
		}
		if seen[c.UnitID] {
			return nil, fmt.Errorf("duplicate covariate %s", c.UnitID)
		}
		seen[c.UnitID] = true
		out = append(out, copyCovariate(c))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UnitID < out[j].UnitID })
	return out, nil
}

func copyCovariate(c Covariate) Covariate {
	out := c
	if c.Labels != nil {
		labels := make(map[string]string, len(c.Labels))
		for k, v := range c.Labels {
			labels[k] = v
		}
		out.Labels = labels
	}
	return out
}

// inputDigest identifies the frozen inputs (weights, distance cap, covariates)
// independently of the resulting pairs.
func inputDigest(w Weights, maxDistance float64, covariates []Covariate) (string, error) {
	return model.CanonicalDigest(struct {
		Weights     Weights     `json:"weights"`
		MaxDistance float64     `json:"max_distance"`
		Covariates  []Covariate `json:"covariates"`
	}{w, maxDistance, covariates})
}

// Publisher stores published pairings keyed by plan revision. A pairing that
// has already been published is immutable: repeated identical publishes return
// the stored value, and changed candidates are rejected so they can only take
// effect in a new plan.
type Publisher struct {
	entries map[string]publishedPairing
}

type publishedPairing struct {
	pairing model.Pairing
	input   string
}

func NewPublisher() *Publisher { return &Publisher{entries: map[string]publishedPairing{}} }

func publisherKey(planID string, revision int64) string {
	return fmt.Sprintf("%s/%d", planID, revision)
}

func (p *Publisher) Publish(plan model.Plan, covariates []Covariate, w Weights, maxDistance float64, createdAt int64) (model.Pairing, error) {
	cov, err := normalizeCovariates(covariates)
	if err != nil {
		return model.Pairing{}, err
	}
	input, err := inputDigest(w, maxDistance, cov)
	if err != nil {
		return model.Pairing{}, err
	}
	key := publisherKey(plan.ID, plan.Revision)
	if existing, ok := p.entries[key]; ok {
		if existing.input != input {
			return model.Pairing{}, fmt.Errorf("pairing for plan %s revision %d is already published; changed candidates only apply to a new plan", plan.ID, plan.Revision)
		}
		return existing.pairing, nil
	}
	pr, err := Publish(plan, cov, w, maxDistance, createdAt)
	if err != nil {
		return model.Pairing{}, err
	}
	p.entries[key] = publishedPairing{pr, input}
	return pr, nil
}

func (p *Publisher) Get(planID string, revision int64) (model.Pairing, bool) {
	e, ok := p.entries[publisherKey(planID, revision)]
	if !ok {
		return model.Pairing{}, false
	}
	return e.pairing, true
}
