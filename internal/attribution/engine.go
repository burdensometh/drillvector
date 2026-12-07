package attribution

import (
	"errors"
	"fmt"
	"math"

	"drillvector/internal/model"
	"drillvector/internal/planner"
	"drillvector/internal/stats"
	"drillvector/internal/topology"
)

// Options is the complete analysis input. The legacy fields describe the
// frozen baseline analysis; Estimator/EstimatorVersion and Strategy/
// StrategyVersion select versioned, registry-backed methods. When both
// selectors are empty the engine reproduces the frozen baseline method and
// the legacy overlap rule exactly. An explicitly named but unknown method or
// strategy is an error — the engine never falls back to a default
// implementation for a requested identity.
type Options struct {
	PreWindow           model.Window `json:"pre_window"`
	PostWindow          model.Window `json:"post_window"`
	Confidence          float64      `json:"confidence"`
	BootstrapIterations int          `json:"bootstrap_iterations"`
	Seed                int64        `json:"seed"`
	ExcludeOverlap      bool         `json:"exclude_overlap"`
	DeduplicateRetries  bool         `json:"deduplicate_retries"`
	MinimumPerCohort    int          `json:"minimum_per_cohort"`

	// Estimator selects the confidence-interval method ("" => frozen baseline
	// cluster bootstrap). It may be given as "name@version".
	Estimator        string `json:"estimator,omitempty"`
	EstimatorVersion string `json:"estimator_version,omitempty"`
	// Method/MethodVersion are aliases for Estimator/EstimatorVersion for
	// callers that name the analysis method directly. Estimator wins when both
	// are set.
	Method        string `json:"method,omitempty"`
	MethodVersion string `json:"method_version,omitempty"`
	// Strategy selects the contamination / exclusion strategy ("" => the
	// legacy overlap heuristic when ExcludeOverlap is set, otherwise none).
	Strategy        string `json:"strategy,omitempty"`
	StrategyVersion string `json:"strategy_version,omitempty"`
	// Contamination/ContaminationVersion are aliases for Strategy/
	// StrategyVersion. Strategy wins when both are set.
	Contamination        string `json:"contamination,omitempty"`
	ContaminationVersion string `json:"contamination_version,omitempty"`
	// Strategy parameters, embedded into the exclusion identity.
	MinExposureProbability float64 `json:"min_exposure_probability,omitempty"`
	RejectAnyOverlap       bool    `json:"reject_any_overlap,omitempty"`
	AllowSamePerturbation  bool    `json:"allow_same_perturbation,omitempty"`
	RequireEvidence        bool    `json:"require_evidence,omitempty"`
}

// estimatorSelector resolves the effective estimator name/version, honoring
// the Method alias.
func (o Options) estimatorSelector() (name, version string) {
	if o.Estimator != "" || o.EstimatorVersion != "" {
		return o.Estimator, o.EstimatorVersion
	}
	return o.Method, o.MethodVersion
}

// strategySelector resolves the effective contamination strategy
// name/version, honoring the Contamination alias.
func (o Options) strategySelector() (name, version string) {
	if o.Strategy != "" || o.StrategyVersion != "" {
		return o.Strategy, o.StrategyVersion
	}
	return o.Contamination, o.ContaminationVersion
}

type Engine struct {
	Graph *topology.Graph
	// Estimators/Strategies optionally override the built-in catalogs. When
	// nil the shared default registries are used.
	Estimators *EstimatorRegistry
	Strategies *StrategyRegistry
}

func (e *Engine) estimatorRegistry() *EstimatorRegistry {
	if e.Estimators != nil {
		return e.Estimators
	}
	return DefaultEstimatorRegistry()
}

func (e *Engine) strategyRegistry() *StrategyRegistry {
	if e.Strategies != nil {
		return e.Strategies
	}
	return DefaultStrategyRegistry()
}

// Analyze runs the analysis described by opts and returns the attributed
// result. The returned Attribution carries the full AnalysisIdentity and the
// sample manifest; its Digest is the deterministic content digest.
func (e *Engine) Analyze(plan model.Plan, snapshot model.EvidenceSnapshot, opts Options) (model.Attribution, error) {
	if e.Graph == nil {
		return model.Attribution{}, errors.New("topology is required")
	}
	if plan.TopologyRevision != e.Graph.Revision() {
		return model.Attribution{}, errors.New("plan topology revision mismatch")
	}
	if !opts.PreWindow.Valid() || !opts.PostWindow.Valid() {
		return model.Attribution{}, errors.New("pre and post windows are required")
	}
	if opts.PreWindow.Overlaps(opts.PostWindow) {
		return model.Attribution{}, errors.New("pre and post windows overlap")
	}
	cfg, err := resolveConfig(plan, snapshot, opts)
	if err != nil {
		return model.Attribution{}, err
	}
	est, err := e.estimatorRegistry().Resolve(cfg.Identity.Estimator.Name, cfg.Identity.Estimator.Version)
	if err != nil {
		return model.Attribution{}, err
	}
	strat, err := e.strategyRegistry().Resolve(cfg.Identity.Exclusions.Contamination.Name, cfg.Identity.Exclusions.Contamination.Version)
	if err != nil {
		return model.Attribution{}, err
	}
	excludeUnits, err := strat.Run(plan, snapshot, cfg.Identity.Exclusions, e.Graph)
	if err != nil {
		return model.Attribution{}, fmt.Errorf("contamination strategy %s: %w", strat.Ref().String(), err)
	}
	sample, err := selectSamples(plan, snapshot, cfg.Identity, excludeUnits)
	if err != nil {
		return model.Attribution{}, err
	}
	interval, err := est.Run(sample.Clusters, cfg.Identity.Confidence, cfg.Identity.BootstrapIterations, cfg.Identity.Seed)
	if err != nil {
		return model.Attribution{}, err
	}
	exposure, err := e.exposureMapE(plan)
	if err != nil {
		return model.Attribution{}, err
	}
	a := model.Attribution{
		PlanID:             plan.ID,
		PlanRevision:       plan.Revision,
		TopologyRevision:   plan.TopologyRevision,
		EvidenceGeneration: snapshot.Generation,
		Metric:             plan.Metric,
		Method:             cfg.MethodLabel,
		MethodVersion:      cfg.Identity.Estimator.Version,
		Identity:           cfg.Identity,
		IdentityDigest:     cfg.IdentityDigest,
		Sample:             sample.Manifest,
		Interval:           interval,
		Buckets:            sample.Buckets,
		Excluded:           sample.Excluded,
		Exposure:           exposure,
		CreatedAt:          model.NowUnixNano(),
	}
	a.Digest, err = a.ContentDigest()
	if err != nil {
		return model.Attribution{}, err
	}
	return a, nil
}

// PreparedSample is the rule-filtered analysis input plus its manifest. It is
// exposed for revision decomposition and parallel evaluation.
type PreparedSample struct {
	Clusters []stats.Cluster
	Buckets  []model.Bucket
	Excluded map[string]string
	Manifest model.SampleManifest
}

// Prepare resolves the effective identity and applies the exclusion rules,
// returning the prepared clusters without running an estimator.
func (e *Engine) Prepare(plan model.Plan, snapshot model.EvidenceSnapshot, opts Options) (*PreparedSample, model.AnalysisIdentity, error) {
	if e.Graph == nil {
		return nil, model.AnalysisIdentity{}, errors.New("topology is required")
	}
	if plan.TopologyRevision != e.Graph.Revision() {
		return nil, model.AnalysisIdentity{}, errors.New("plan topology revision mismatch")
	}
	if !opts.PreWindow.Valid() || !opts.PostWindow.Valid() {
		return nil, model.AnalysisIdentity{}, errors.New("pre and post windows are required")
	}
	if opts.PreWindow.Overlaps(opts.PostWindow) {
		return nil, model.AnalysisIdentity{}, errors.New("pre and post windows overlap")
	}
	cfg, err := resolveConfig(plan, snapshot, opts)
	if err != nil {
		return nil, model.AnalysisIdentity{}, err
	}
	strat, err := e.strategyRegistry().Resolve(cfg.Identity.Exclusions.Contamination.Name, cfg.Identity.Exclusions.Contamination.Version)
	if err != nil {
		return nil, model.AnalysisIdentity{}, err
	}
	excludeUnits, err := strat.Run(plan, snapshot, cfg.Identity.Exclusions, e.Graph)
	if err != nil {
		return nil, model.AnalysisIdentity{}, fmt.Errorf("contamination strategy %s: %w", strat.Ref().String(), err)
	}
	sample, err := selectSamples(plan, snapshot, cfg.Identity, excludeUnits)
	if err != nil {
		return nil, model.AnalysisIdentity{}, err
	}
	return sample, cfg.Identity, nil
}

// Estimate applies the registry estimator named by id to a prepared sample.
func (e *Engine) Estimate(sample *PreparedSample, id model.AnalysisIdentity) (model.Interval, error) {
	if sample == nil {
		return model.Interval{}, errors.New("prepared sample is required")
	}
	est, err := e.estimatorRegistry().Resolve(id.Estimator.Name, id.Estimator.Version)
	if err != nil {
		return model.Interval{}, err
	}
	return est.Run(sample.Clusters, id.Confidence, id.BootstrapIterations, id.Seed)
}

// exposureMapE recomputes the max-per-service topology exposure across the
// plan's perturbations, failing closed on graph errors (baseline behavior).
func (e *Engine) exposureMapE(plan model.Plan) (map[string]float64, error) {
	exposure := map[string]float64{}
	for _, p := range plan.Perturbations {
		x, err := e.Graph.Exposure(p.ServiceID, 1e-9, 500)
		if err != nil {
			return nil, err
		}
		for id, v := range x {
			if v > exposure[id] {
				exposure[id] = v
			}
		}
	}
	return exposure, nil
}

func sum(v []float64) float64 {
	s := 0.0
	for _, x := range v {
		s += x
	}
	return s
}

func IndependentReference(plan model.Plan, snapshot model.EvidenceSnapshot, pre, post model.Window) (float64, error) {
	assign := planner.AssignmentMap(plan)
	type agg struct{ tp, tq, cp, cq []float64 }
	by := map[string]*agg{}
	logical := map[string]bool{}
	for _, ev := range snapshot.Events {
		if ev.Kind != model.RequestEvidence || ev.Metric != plan.Metric {
			continue
		}
		a, ok := assign[ev.UnitID]
		if !ok {
			continue
		}
		key := ev.UnitID + "\x00" + ev.LogicalRequest
		if ev.LogicalRequest != "" && logical[key] {
			continue
		}
		logical[key] = true
		x := by[a.Stratum]
		if x == nil {
			x = &agg{}
			by[a.Stratum] = x
		}
		if pre.Contains(ev.EventTime) {
			if a.Cohort == model.Treatment {
				x.tp = append(x.tp, ev.Value)
			} else {
				x.cp = append(x.cp, ev.Value)
			}
		} else if post.Contains(ev.EventTime) {
			if a.Cohort == model.Treatment {
				x.tq = append(x.tq, ev.Value)
			} else {
				x.cq = append(x.cq, ev.Value)
			}
		}
	}
	var vals []float64
	for _, x := range by {
		if len(x.tp) == 0 || len(x.tq) == 0 || len(x.cp) == 0 || len(x.cq) == 0 {
			continue
		}
		v, err := stats.DifferenceInDifferences(x.tp, x.tq, x.cp, x.cq)
		if err != nil {
			return 0, err
		}
		vals = append(vals, v)
	}
	if len(vals) == 0 {
		return 0, errors.New("no complete reference strata")
	}
	return stats.Mean(vals)
}

func CompareReference(a model.Attribution, reference, tolerance float64) error {
	if math.Abs(a.Interval.Estimate-reference) > tolerance {
		return fmt.Errorf("estimate %.6f differs from reference %.6f", a.Interval.Estimate, reference)
	}
	if reference < a.Interval.Lower || reference > a.Interval.Upper {
		return fmt.Errorf("reference %.6f lies outside interval [%.6f, %.6f]", reference, a.Interval.Lower, a.Interval.Upper)
	}
	return nil
}
