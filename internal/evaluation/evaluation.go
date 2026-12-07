// Package evaluation runs parallel-style matrices of contamination strategies
// and confidence-interval methods over one frozen plan/topology/evidence
// scope. Every variant carries its full analysis identity; results flow
// through the identity-keyed replay ledger and are classified by revision.
package evaluation

import (
	"fmt"
	"sync"

	"drillvector/internal/attribution"
	"drillvector/internal/model"
	"drillvector/internal/replay"
	"drillvector/internal/revision"
)

// Variant is one named analysis configuration in a matrix.
type Variant struct {
	Name    string
	Options attribution.Options
}

// VariantResult pairs a variant with its ledger record and its comparison
// against the matrix baseline.
type VariantResult struct {
	Name       string               `json:"name"`
	Record     replay.Record        `json:"record"`
	Comparison *revision.Comparison `json:"comparison,omitempty"`
}

// Matrix is the ordered outcome of a variant run.
type Matrix struct {
	Baseline    string          `json:"baseline"`
	ScopeDigest string          `json:"scope_digest"`
	Results     []VariantResult `json:"results"`
}

// Runner executes variants against one engine and ledger.
type Runner struct {
	Engine *attribution.Engine
	Ledger *replay.Ledger
}

// NewRunner wires an engine and a ledger; a nil ledger creates a fresh one.
func NewRunner(engine *attribution.Engine, ledger *replay.Ledger) *Runner {
	if ledger == nil {
		ledger = replay.NewLedger()
	}
	return &Runner{Engine: engine, Ledger: ledger}
}

// Run executes the variants sequentially. baselineIndex selects the variant
// each other result is compared against (typically 0).
func (r *Runner) Run(plan model.Plan, snapshot model.EvidenceSnapshot, variants []Variant, baselineIndex int, at int64) (*Matrix, error) {
	if r.Engine == nil {
		return nil, fmt.Errorf("evaluation runner requires an engine")
	}
	if len(variants) == 0 {
		return nil, fmt.Errorf("at least one variant is required")
	}
	if baselineIndex < 0 || baselineIndex >= len(variants) {
		baselineIndex = 0
	}
	records := make([]replay.Record, len(variants))
	for i, v := range variants {
		rec, err := r.Ledger.Recompute(r.Engine, plan, snapshot, v.Options, at)
		if err != nil {
			return nil, fmt.Errorf("variant %q: %w", v.Name, err)
		}
		records[i] = rec
	}
	return r.buildMatrix(variants, records, baselineIndex), nil
}

// RunParallel executes variants concurrently. The ledger and engine are safe
// for concurrent use; result order matches the input variant order.
func (r *Runner) RunParallel(plan model.Plan, snapshot model.EvidenceSnapshot, variants []Variant, baselineIndex int, at int64) (*Matrix, error) {
	if r.Engine == nil {
		return nil, fmt.Errorf("evaluation runner requires an engine")
	}
	if len(variants) == 0 {
		return nil, fmt.Errorf("at least one variant is required")
	}
	if baselineIndex < 0 || baselineIndex >= len(variants) {
		baselineIndex = 0
	}
	records := make([]replay.Record, len(variants))
	errs := make([]error, len(variants))
	var wg sync.WaitGroup
	for i, v := range variants {
		wg.Add(1)
		go func(i int, v Variant) {
			defer wg.Done()
			rec, err := r.Ledger.Recompute(r.Engine, plan, snapshot, v.Options, at)
			if err != nil {
				errs[i] = fmt.Errorf("variant %q: %w", v.Name, err)
				return
			}
			records[i] = rec
		}(i, v)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return r.buildMatrix(variants, records, baselineIndex), nil
}

func (r *Runner) buildMatrix(variants []Variant, records []replay.Record, baselineIndex int) *Matrix {
	base := records[baselineIndex]
	scope, _ := base.Result.Identity.ScopeDigest()
	m := &Matrix{Baseline: variants[baselineIndex].Name, ScopeDigest: scope, Results: make([]VariantResult, 0, len(variants))}
	for i, v := range variants {
		vr := VariantResult{Name: v.Name, Record: records[i]}
		if i != baselineIndex {
			if cmp, err := revision.CompareRecords(base, records[i]); err == nil {
				vr.Comparison = cmp
			}
		}
		m.Results = append(m.Results, vr)
	}
	return m
}

// Decomposition splits the point-estimate delta between two configurations
// into a sample-set component and an estimator component via a 2x2
// cross-evaluation:
//
//	Δ_total      = E(s2,m2) - E(s1,m1)
//	sample effect = E(s2,m1) - E(s1,m1)   (new sample under old estimator)
//	estimator effect = E(s2,m2) - E(s2,m1) (new estimator on new sample)
//
// The two effects sum to the total (up to floating-point rounding). Seed
// changes do not move the deterministic point estimate of bootstrap methods;
// their interval effects are carried by the revision comparison instead.
type Decomposition struct {
	FromIdentityDigest         string  `json:"from_identity_digest"`
	ToIdentityDigest           string  `json:"to_identity_digest"`
	EstimateFrom               float64 `json:"estimate_from"`
	EstimateTo                 float64 `json:"estimate_to"`
	TotalDelta                 float64 `json:"total_delta"`
	SampleEffect               float64 `json:"sample_effect"`
	EstimatorEffect            float64 `json:"estimator_effect"`
	CrossNewSampleOldEstimator float64 `json:"cross_new_sample_old_estimator"`
}

// Decompose runs the cross-evaluation for two option sets on the same frozen
// plan and evidence snapshot.
func Decompose(engine *attribution.Engine, plan model.Plan, snapshot model.EvidenceSnapshot, from, to attribution.Options) (*Decomposition, error) {
	if engine == nil {
		return nil, fmt.Errorf("engine is required")
	}
	prep1, id1, err := engine.Prepare(plan, snapshot, from)
	if err != nil {
		return nil, fmt.Errorf("from configuration: %w", err)
	}
	prep2, id2, err := engine.Prepare(plan, snapshot, to)
	if err != nil {
		return nil, fmt.Errorf("to configuration: %w", err)
	}
	e11, err := engine.Estimate(prep1, id1)
	if err != nil {
		return nil, err
	}
	e22, err := engine.Estimate(prep2, id2)
	if err != nil {
		return nil, err
	}
	e21, err := engine.Estimate(prep2, id1)
	if err != nil {
		return nil, err
	}
	d := &Decomposition{
		FromIdentityDigest:         id1.DigestHex(),
		ToIdentityDigest:           id2.DigestHex(),
		EstimateFrom:               e11.Estimate,
		EstimateTo:                 e22.Estimate,
		TotalDelta:                 e22.Estimate - e11.Estimate,
		SampleEffect:               e21.Estimate - e11.Estimate,
		EstimatorEffect:            e22.Estimate - e21.Estimate,
		CrossNewSampleOldEstimator: e21.Estimate,
	}
	return d, nil
}
