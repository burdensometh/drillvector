package waves

import (
	"errors"
	"math"
	"math/rand"
	"sort"

	"drillvector/internal/model"
	"drillvector/internal/planner"
	"drillvector/internal/stats"
	"drillvector/internal/topology"
)

// Options configures per-wave before/after attribution. Windows are derived
// from each wave's evidenced actual start: pre = [Start-PreDuration, Start),
// post = [Start, Start+PostDuration), clipped to the wave's actual terminal
// boundary when the wave has ended or been aborted.
type Options struct {
	PreDuration         int64
	PostDuration        int64
	Confidence          float64
	BootstrapIterations int
	Seed                int64
	DeduplicateRetries  bool
	MinimumPerCohort    int
	// Horizon bounds post windows for still-ongoing waves (e.g. the snapshot
	// coverage end). Zero means Start+PostDuration is used directly.
	Horizon int64
}

func (o *Options) defaults() {
	if o.Confidence == 0 {
		o.Confidence = .95
	}
	if o.BootstrapIterations == 0 {
		o.BootstrapIterations = 1000
	}
	if o.MinimumPerCohort == 0 {
		o.MinimumPerCohort = 2
	}
	if o.Seed == 0 {
		// Fixed deterministic seed: recomputation over identical pinned inputs
		// must produce byte-identical intervals.
		o.Seed = 20261207
	}
}

// Counts summarizes the records participating in a wave estimate.
type Counts struct {
	TreatmentPre    int `json:"treatment_pre"`
	TreatmentPost   int `json:"treatment_post"`
	ControlPre      int `json:"control_pre"`
	ControlPost     int `json:"control_post"`
	ExcludedRecords int `json:"excluded_records"`
}

// Result is the immutable attribution for one wave at one pinned pair of
// fact/evidence generations.
type Result struct {
	WaveID             string `json:"wave_id"`
	Index              int    `json:"index"`
	Status             Status `json:"status"`
	ServiceID          string `json:"service_id"`
	PerturbationID     string `json:"perturbation_id"`
	PlanID             string `json:"plan_id"`
	PlanRevision       int64  `json:"plan_revision"`
	TopologyRevision   string `json:"topology_revision"`
	EvidenceGeneration int64  `json:"evidence_generation"`
	BookGeneration     int64  `json:"book_generation"`
	Metric             string `json:"metric"`

	ActualStart int64        `json:"actual_start"`
	ActualEnd   int64        `json:"actual_end"`
	PreWindow   model.Window `json:"pre_window"`
	PostWindow  model.Window `json:"post_window"`

	StartAnchors []Anchor `json:"start_anchors"`
	EndAnchors   []Anchor `json:"end_anchors"`

	DeclaredUnits       []string `json:"declared_units"`
	ExecutedUnits       []string `json:"executed_units"`
	TreatmentUnits      []string `json:"treatment_units"`
	ControlUnits        []string `json:"control_units"`
	AlreadyExposedUnits []string `json:"already_exposed_units"`
	NotExecutedUnits    []string `json:"not_executed_units"`

	Buckets  []model.Bucket    `json:"buckets"`
	Interval model.Interval    `json:"interval"`
	Estimate float64           `json:"estimate"`
	Counts   Counts            `json:"counts"`
	Complete bool              `json:"complete"`
	Reason   string            `json:"reason,omitempty"`
	Excluded map[string]string `json:"excluded,omitempty"`

	Digest string `json:"digest"`
}

// Report is the full multi-wave attribution at a pinned book/evidence pair.
// It carries the resolved wave timeline (with boundary evidence anchors) and
// one result per wave. Its digest is deterministic: no wall-clock stamp is
// included, so recomputing the same pinned inputs reproduces it exactly.
type Report struct {
	PlanID             string   `json:"plan_id"`
	PlanRevision       int64    `json:"plan_revision"`
	TopologyRevision   string   `json:"topology_revision"`
	Metric             string   `json:"metric"`
	EvidenceGeneration int64    `json:"evidence_generation"`
	EvidenceDigest     string   `json:"evidence_digest"`
	BookGeneration     int64    `json:"book_generation"`
	BookDigest         string   `json:"book_digest"`
	Waves              []Wave   `json:"waves"`
	Results            []Result `json:"results"`
	Passed             bool     `json:"passed"`
	Digest             string   `json:"digest"`
}

// Engine computes wave attributions. A nil Graph skips the topology revision
// pin (wave facts already carry the target service identity); when set, the
// plan revision must match the loaded topology like the classic engine.
type Engine struct{ Graph *topology.Graph }

type unitSpan struct {
	waveID string
	start  int64
	end    int64
}

// Analyze runs the wave attribution over a pinned book snapshot and evidence
// snapshot.
func (e *Engine) Analyze(plan model.Plan, book BookSnapshot, evidence model.EvidenceSnapshot, opts Options) (*Report, error) {
	opts.defaults()
	if plan.ID == "" {
		return nil, errors.New("plan id is required")
	}
	if plan.Metric == "" {
		return nil, errors.New("plan metric is required")
	}
	if opts.PreDuration <= 0 || opts.PostDuration <= 0 {
		return nil, errors.New("pre and post durations must be positive")
	}
	if opts.Confidence <= 0 || opts.Confidence >= 1 {
		return nil, errors.New("confidence must be in (0,1)")
	}
	if e.Graph != nil && plan.TopologyRevision != e.Graph.Revision() {
		return nil, errors.New("plan topology revision mismatch")
	}
	waves, err := Resolve(book, evidence)
	if err != nil {
		return nil, err
	}
	if len(waves) == 0 {
		return nil, errors.New("no wave facts in book")
	}
	assign := planner.AssignmentMap(plan)

	// Cumulative execution order: waves are already ordered by Index/start.
	// priorExecuted[i] is the union of executed units of strictly earlier waves.
	priorExecuted := make([]map[string]bool, len(waves))
	cumulative := map[string]bool{}
	for i, w := range waves {
		prior := map[string]bool{}
		for u := range cumulative {
			prior[u] = true
		}
		priorExecuted[i] = prior
		for _, u := range w.ExecutedUnits {
			cumulative[u] = true
		}
	}
	// Exposure spans per unit from every resolved wave, used for record-level
	// protection of the unperturbed sample.
	spansByUnit := map[string][]unitSpan{}
	horizon := opts.Horizon
	if horizon <= 0 {
		horizon = evidenceMaxTime(evidence)
	}
	for _, w := range waves {
		sp := w.ExposureSpan(horizon)
		for _, u := range w.ExecutedUnits {
			spansByUnit[u] = append(spansByUnit[u], unitSpan{waveID: w.ID, start: sp.Start, end: sp.End})
		}
	}

	report := &Report{
		PlanID:             plan.ID,
		PlanRevision:       plan.Revision,
		TopologyRevision:   plan.TopologyRevision,
		Metric:             plan.Metric,
		EvidenceGeneration: evidence.Generation,
		EvidenceDigest:     evidence.Digest,
		BookGeneration:     book.Generation,
		BookDigest:         book.Digest,
		Waves:              waves,
		Results:            make([]Result, 0, len(waves)),
	}
	allComplete := true
	for i, w := range waves {
		r := e.analyzeWave(plan, w, book.Generation, priorExecuted[i], spansByUnit, assign, evidence, opts)
		report.Results = append(report.Results, r)
		if !r.Complete {
			allComplete = false
		}
	}
	report.Passed = allComplete && len(report.Results) > 0
	report.Digest = ""
	d, err := model.CanonicalDigest(*report)
	if err != nil {
		return nil, err
	}
	report.Digest = d
	return report, nil
}

// Analyze is the package-level convenience entry point with no graph pin.
func Analyze(plan model.Plan, book BookSnapshot, evidence model.EvidenceSnapshot, opts Options) (*Report, error) {
	return (&Engine{}).Analyze(plan, book, evidence, opts)
}

type stratumValues struct {
	tPre, tPost, cPre, cPost []float64
}
type unitSeries struct {
	arm  model.Cohort
	pre  []float64
	post []float64
}

func (e *Engine) analyzeWave(
	plan model.Plan,
	w Wave,
	bookGen int64,
	priorExposed map[string]bool,
	spansByUnit map[string][]unitSpan,
	assign map[string]model.Assignment,
	evidence model.EvidenceSnapshot,
	opts Options,
) Result {
	r := Result{
		WaveID: w.ID, Index: w.Index, Status: w.Status, ServiceID: w.ServiceID,
		PerturbationID: w.PerturbationID, PlanID: plan.ID, PlanRevision: plan.Revision,
		TopologyRevision: plan.TopologyRevision, EvidenceGeneration: evidence.Generation,
		BookGeneration: bookGen, Metric: plan.Metric, ActualStart: w.ActualStart, ActualEnd: w.ActualEnd,
		StartAnchors: w.StartAnchors, EndAnchors: w.EndAnchors,
		DeclaredUnits:    append([]string(nil), w.DeclaredUnits...),
		ExecutedUnits:    append([]string(nil), w.ExecutedUnits...),
		NotExecutedUnits: append([]string(nil), w.NotExecutedUnits...),
		Excluded:         map[string]string{},
	}
	if w.ActualStart <= 0 {
		r.Reason = "wave has no evidenced or fact-recorded start"
		r.Digest, _ = digestResult(r)
		return r
	}
	pre := model.Window{Start: w.ActualStart - opts.PreDuration, End: w.ActualStart}
	postEnd := w.ActualStart + opts.PostDuration
	if w.ActualEnd > w.ActualStart && w.ActualEnd < postEnd {
		postEnd = w.ActualEnd
	}
	post := model.Window{Start: w.ActualStart, End: postEnd}
	r.PreWindow, r.PostWindow = pre, post
	if !post.Valid() {
		r.Reason = "wave actual end precedes the post window start"
		r.Digest, _ = digestResult(r)
		return r
	}

	treatmentSet := map[string]bool{}
	for _, u := range w.ExecutedUnits {
		treatmentSet[u] = true
	}
	for _, u := range w.ExecutedUnits {
		if _, ok := assign[u]; ok {
			r.TreatmentUnits = append(r.TreatmentUnits, u)
		}
	}
	sort.Strings(r.TreatmentUnits)

	// Control candidates: every assigned unit that is not this wave's treatment
	// and was not executed by an earlier wave. Later-wave and never-waved
	// units qualify; record-level span filtering removes any observation that
	// lands inside another active wave interval.
	controlSet := map[string]bool{}
	already := map[string]bool{}
	for u := range assign {
		if treatmentSet[u] {
			continue
		}
		if priorExposed[u] {
			already[u] = true
			continue
		}
		controlSet[u] = true
	}
	for u := range priorExposed {
		if _, ok := assign[u]; ok && !treatmentSet[u] {
			already[u] = true
		}
	}
	r.AlreadyExposedUnits = sortedKeys(already)
	for u := range controlSet {
		r.ControlUnits = append(r.ControlUnits, u)
	}
	sort.Strings(r.ControlUnits)

	byStratum := map[string]*stratumValues{}
	byUnit := map[string]*unitSeries{}
	seenLogical := map[string]bool{}
	excludedCount := 0

	addValue := func(stratum, unit string, arm model.Cohort, t int64, v float64) {
		sv := byStratum[stratum]
		if sv == nil {
			sv = &stratumValues{}
			byStratum[stratum] = sv
		}
		us := byUnit[unit]
		if us == nil {
			us = &unitSeries{arm: arm}
			byUnit[unit] = us
		}
		switch {
		case arm == model.Treatment && pre.Contains(t):
			sv.tPre = append(sv.tPre, v)
			us.pre = append(us.pre, v)
		case arm == model.Treatment && post.Contains(t):
			sv.tPost = append(sv.tPost, v)
			us.post = append(us.post, v)
		case arm == model.Control && pre.Contains(t):
			sv.cPre = append(sv.cPre, v)
			us.pre = append(us.pre, v)
		case arm == model.Control && post.Contains(t):
			sv.cPost = append(sv.cPost, v)
			us.post = append(us.post, v)
		}
	}

	for _, ev := range evidence.Events {
		if ev.Kind != model.RequestEvidence || ev.Metric != plan.Metric {
			continue
		}
		if !pre.Contains(ev.EventTime) && !post.Contains(ev.EventTime) {
			continue
		}
		a, ok := assign[ev.UnitID]
		if !ok {
			r.Excluded[ev.ID] = "unit is not assigned to the plan"
			excludedCount++
			continue
		}
		if opts.DeduplicateRetries && ev.LogicalRequest != "" {
			key := ev.UnitID + "\x00" + ev.LogicalRequest
			if seenLogical[key] {
				r.Excluded[ev.ID] = "retry attempt deduplicated"
				excludedCount++
				continue
			}
			seenLogical[key] = true
		}
		var arm model.Cohort
		switch {
		case treatmentSet[ev.UnitID]:
			// A treatment unit already exposed by an earlier wave carries
			// prior perturbation into this wave's baseline; drop the record.
			if priorExposed[ev.UnitID] {
				r.Excluded[ev.ID] = "unit was already exposed by an earlier wave"
				excludedCount++
				continue
			}
			arm = model.Treatment
		case priorExposed[ev.UnitID]:
			// The core cumulative rule: an already-exposed unit can never
			// re-enter a later wave's unperturbed sample.
			r.Excluded[ev.ID] = "unit was already exposed by an earlier wave"
			excludedCount++
			continue
		case controlSet[ev.UnitID]:
			if coveredByOtherSpan(spansByUnit[ev.UnitID], ev.EventTime, w.ID) {
				r.Excluded[ev.ID] = "control record falls inside another active wave interval"
				excludedCount++
				continue
			}
			arm = model.Control
		default:
			r.Excluded[ev.ID] = "unit is not eligible for this wave cohort"
			excludedCount++
			continue
		}
		addValue(a.Stratum, ev.UnitID, arm, ev.EventTime, ev.Value)
	}

	// Build stratum buckets (same conventions as the classic engine).
	keys := make([]string, 0, len(byStratum))
	for k := range byStratum {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	clusters := make([]stats.Cluster, 0, len(keys))
	completeDiDs := make([]float64, 0, len(keys))
	completeWeights := make([]float64, 0, len(keys))
	for _, k := range keys {
		v := byStratum[k]
		b := model.Bucket{Stratum: k, WindowStart: post.Start, WindowEnd: post.End, TreatmentN: len(v.tPost), ControlN: len(v.cPost)}
		r.Counts.TreatmentPre += len(v.tPre)
		r.Counts.TreatmentPost += len(v.tPost)
		r.Counts.ControlPre += len(v.cPre)
		r.Counts.ControlPost += len(v.cPost)
		if len(v.tPre) < opts.MinimumPerCohort || len(v.tPost) < opts.MinimumPerCohort ||
			len(v.cPre) < opts.MinimumPerCohort || len(v.cPost) < opts.MinimumPerCohort {
			b.Contaminated = true
			b.Reason = "insufficient paired observations"
			r.Buckets = append(r.Buckets, b)
			continue
		}
		b.TreatmentPre, _ = stats.Mean(v.tPre)
		b.ControlPre, _ = stats.Mean(v.cPre)
		b.TreatmentSum = sumF(v.tPost)
		b.ControlSum = sumF(v.cPost)
		clusters = append(clusters, stats.Cluster{ID: k, TPre: v.tPre, TPost: v.tPost, CPre: v.cPre, CPost: v.cPost, Weight: float64(len(v.tPost) + len(v.cPost))})
		did, _ := stats.DifferenceInDifferences(v.tPre, v.tPost, v.cPre, v.cPost)
		completeDiDs = append(completeDiDs, did)
		completeWeights = append(completeWeights, float64(len(v.tPost)+len(v.cPost)))
		r.Buckets = append(r.Buckets, b)
	}
	r.Counts.ExcludedRecords = excludedCount

	// Point estimate: weighted stratified DiD over complete strata.
	if len(clusters) >= 1 {
		if est, err := stats.WeightedMean(completeDiDs, completeWeights); err == nil {
			r.Estimate = est
		}
	} else {
		// Fallback: pooled DiD across every collected unit series.
		var tp, tq, cp, cq []float64
		for _, us := range byUnit {
			if us.arm == model.Treatment {
				tp = append(tp, us.pre...)
				tq = append(tq, us.post...)
			} else {
				cp = append(cp, us.pre...)
				cq = append(cq, us.post...)
			}
		}
		if len(tp) > 0 && len(tq) > 0 && len(cp) > 0 && len(cq) > 0 {
			if did, err := stats.DifferenceInDifferences(tp, tq, cp, cq); err == nil {
				r.Estimate = did
			}
		}
	}

	// Interval: stratum cluster bootstrap when at least two complete strata;
	// otherwise a deterministic unit-cluster bootstrap fallback.
	switch {
	case len(clusters) >= 2:
		est, lo, hi, err := stats.ClusterBootstrap(clusters, opts.BootstrapIterations, opts.Seed+int64(r.Index), opts.Confidence)
		if err == nil {
			r.Interval = model.Interval{Estimate: est, Lower: lo, Upper: hi, Level: opts.Confidence}
			r.Estimate = est
		} else {
			r.Reason = "bootstrap failed: " + err.Error()
		}
	default:
		if est, lo, hi, err := unitBootstrap(byUnit, opts.BootstrapIterations, opts.Seed+int64(r.Index), opts.Confidence); err == nil {
			r.Interval = model.Interval{Estimate: est, Lower: lo, Upper: hi, Level: opts.Confidence}
		} else if r.Reason == "" {
			r.Reason = "interval bootstrap unavailable: " + err.Error()
		}
	}

	r.Complete = r.Counts.TreatmentPre >= opts.MinimumPerCohort &&
		r.Counts.TreatmentPost >= opts.MinimumPerCohort &&
		r.Counts.ControlPre >= opts.MinimumPerCohort &&
		r.Counts.ControlPost >= opts.MinimumPerCohort &&
		len(clusters) >= 1
	if !r.Complete && r.Reason == "" {
		r.Reason = "insufficient observations for a paired wave estimate"
	}
	if len(r.Excluded) == 0 {
		r.Excluded = nil
	}
	r.Digest, _ = digestResult(r)
	return r
}

func digestResult(r Result) (string, error) {
	c := r
	c.Digest = ""
	return model.CanonicalDigest(c)
}

func coveredByOtherSpan(spans []unitSpan, t int64, selfWave string) bool {
	for _, s := range spans {
		if s.waveID == selfWave {
			continue
		}
		if t >= s.start && t < s.end {
			return true
		}
	}
	return false
}

func evidenceMaxTime(snap model.EvidenceSnapshot) int64 {
	mx := int64(0)
	for _, e := range snap.Events {
		if e.EventTime > mx {
			mx = e.EventTime
		}
	}
	return mx
}

func sumF(v []float64) float64 {
	s := 0.0
	for _, x := range v {
		s += x
	}
	return s
}

// unitBootstrap resamples processing units within each arm and computes the
// DiD of unit-level pre/post means. It is the fallback when a wave has only a
// single stratum; it stays deterministic for a fixed seed.
func unitBootstrap(byUnit map[string]*unitSeries, iterations int, seed int64, level float64) (estimate, lower, upper float64, err error) {
	if iterations < 100 {
		iterations = 200
	}
	if level <= 0 || level >= 1 {
		level = .95
	}
	var treat, control [][2][]float64 // [pre, post] per unit
	for _, us := range byUnit {
		if len(us.pre) == 0 || len(us.post) == 0 {
			continue
		}
		if us.arm == model.Treatment {
			treat = append(treat, [2][]float64{us.pre, us.post})
		} else {
			control = append(control, [2][]float64{us.pre, us.post})
		}
	}
	if len(treat) == 0 || len(control) == 0 {
		return 0, 0, 0, errors.New("unit bootstrap needs treatment and control units with pre/post data")
	}
	diD := func(t, c [][2][]float64) (float64, error) {
		tPre := unitArmMean(t, 0)
		tPost := unitArmMean(t, 1)
		cPre := unitArmMean(c, 0)
		cPost := unitArmMean(c, 1)
		if math.IsNaN(tPre) || math.IsNaN(tPost) || math.IsNaN(cPre) || math.IsNaN(cPost) {
			return 0, errors.New("non-finite unit means")
		}
		return (tPost - tPre) - (cPost - cPre), nil
	}
	estimate, err = diD(treat, control)
	if err != nil {
		return 0, 0, 0, err
	}
	rng := rand.New(rand.NewSource(seed))
	draws := make([]float64, 0, iterations)
	for i := 0; i < iterations; i++ {
		ts := resampleUnits(treat, rng)
		cs := resampleUnits(control, rng)
		v, e := diD(ts, cs)
		if e != nil {
			return 0, 0, 0, e
		}
		draws = append(draws, v)
	}
	alpha := (1 - level) / 2
	lower, err = stats.Quantile(draws, alpha)
	if err != nil {
		return 0, 0, 0, err
	}
	upper, err = stats.Quantile(draws, 1-alpha)
	return
}

func unitArmMean(units [][2][]float64, side int) float64 {
	sum, n := 0.0, 0
	for _, u := range units {
		m, err := stats.Mean(u[side])
		if err != nil {
			continue
		}
		sum += m
		n++
	}
	if n == 0 {
		return math.NaN()
	}
	return sum / float64(n)
}

func resampleUnits(units [][2][]float64, rng *rand.Rand) [][2][]float64 {
	out := make([][2][]float64, len(units))
	for i := range out {
		out[i] = units[rng.Intn(len(units))]
	}
	return out
}
