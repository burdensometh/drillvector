// Package revision compares attribution revisions and attributes observed
// differences to either the analyzed sample set (contamination/exclusion rules
// and windows) or the estimator (method version and its parameters, including
// the random seed).
package revision

import (
	"errors"
	"fmt"
	"sort"

	"drillvector/internal/model"
	"drillvector/internal/replay"
)

// Classification codes for a revision comparison.
const (
	ClassIdentical      = "identical"
	ClassCoordinates    = "coordinates"
	ClassExclusionRules = "exclusion_rules"
	ClassSampleSet      = "sample_set"
	ClassEstimator      = "estimator"
	ClassMixed          = "mixed"
	ClassUnclassified   = "unclassified"

	KindCoordinates    = "coordinates"
	KindWindows        = "windows"
	KindExclusionRules = "exclusion_rules"
	KindSampleSet      = "sample_set"
	KindEstimator      = "estimator"
)

// FieldChange records one identity parameter that differs.
type FieldChange struct {
	Field string `json:"field"`
	From  string `json:"from,omitempty"`
	To    string `json:"to,omitempty"`
}

// SampleSetDelta describes the difference between the consumed sample sets.
type SampleSetDelta struct {
	Equal bool `json:"equal"`

	FingerprintFrom string `json:"fingerprint_from"`
	FingerprintTo   string `json:"fingerprint_to"`

	IncludedCountFrom int `json:"included_count_from"`
	IncludedCountTo   int `json:"included_count_to"`

	// AddedEvidenceIDs are consumed by b but not by a.
	AddedEvidenceIDs []string `json:"added_evidence_ids"`
	// RemovedEvidenceIDs are consumed by a but not by b.
	RemovedEvidenceIDs []string `json:"removed_evidence_ids"`
	// NewExclusions are evidence ids excluded in b but not in a.
	NewExclusions []string `json:"new_exclusions"`
	// ResolvedExclusions are evidence ids excluded in a but not in b.
	ResolvedExclusions []string `json:"resolved_exclusions"`
	// ChangedStrata lists strata whose bucket counts/aggregates or rejection
	// state differ.
	ChangedStrata []string `json:"changed_strata"`
}

// Changed reports whether the effective sample set differs.
func (d *SampleSetDelta) Changed() bool { return d != nil && !d.Equal }

// EstimatorDelta describes the difference between estimator identities.
type EstimatorDelta struct {
	Equal bool            `json:"equal"`
	From  model.MethodRef `json:"from"`
	To    model.MethodRef `json:"to"`

	MethodChanged     bool          `json:"method_changed"`
	ConfidenceChanged bool          `json:"confidence_changed"`
	IterationsChanged bool          `json:"iterations_changed"`
	SeedChanged       bool          `json:"seed_changed"`
	ParameterChanges  []FieldChange `json:"parameter_changes"`
}

// Changed reports whether the estimator identity or its parameters differ.
func (d *EstimatorDelta) Changed() bool { return d != nil && !d.Equal }

// MetricDelta carries the interval/estimate deltas.
type MetricDelta struct {
	EstimateDelta float64 `json:"estimate_delta"`
	LowerDelta    float64 `json:"lower_delta"`
	UpperDelta    float64 `json:"upper_delta"`
	LevelFrom     float64 `json:"level_from"`
	LevelTo       float64 `json:"level_to"`
}

// Comparison is the structured verdict for two revisions.
type Comparison struct {
	SchemaVersion int    `json:"schema_version"`
	PlanID        string `json:"plan_id"`

	PlanRevisionFrom int64 `json:"plan_revision_from"`
	PlanRevisionTo   int64 `json:"plan_revision_to"`
	EvidenceGenFrom  int64 `json:"evidence_generation_from"`
	EvidenceGenTo    int64 `json:"evidence_generation_to"`

	// ScopeEqual means same plan revision, topology revision, evidence
	// generation and metric: the two runs are parallel variants of one
	// analysis scope.
	ScopeEqual bool `json:"scope_equal"`
	// Comparable means the same plan and plan revision (the legacy
	// report.Compare rule); cross-plan comparisons are rejected by that API.
	Comparable bool `json:"comparable"`

	FromIdentityDigest string `json:"from_identity_digest"`
	ToIdentityDigest   string `json:"to_identity_digest"`
	FromRevision       int    `json:"from_revision,omitempty"`
	ToRevision         int    `json:"to_revision,omitempty"`

	Identical          bool `json:"identical"`
	CoordinatesChanged bool `json:"coordinates_changed"`
	WindowsChanged     bool `json:"windows_changed"`
	RulesChanged       bool `json:"rules_changed"`
	SampleSetChanged   bool `json:"sample_set_changed"`
	EstimatorChanged   bool `json:"estimator_changed"`

	// Classification is one of the Class* constants.
	Classification string `json:"classification"`
	// ChangeKinds is the sorted, de-duplicated list of granular change kinds.
	ChangeKinds []string `json:"change_kinds"`

	SampleSet *SampleSetDelta `json:"sample_set,omitempty"`
	Estimator *EstimatorDelta `json:"estimator,omitempty"`
	Metrics   MetricDelta     `json:"metrics"`

	Summary string `json:"summary,omitempty"`
}

// Compare builds the structured comparison of two attributions. It never
// falls back to guessing: identity and sample fingerprints are taken from the
// attributions themselves; missing manifests use the legacy bucket/exclusion
// projection.
func Compare(a, b model.Attribution) (*Comparison, error) {
	if a.PlanID == "" || b.PlanID == "" {
		return nil, errors.New("comparison requires complete attributions")
	}
	c := &Comparison{
		SchemaVersion:      1,
		PlanID:             a.PlanID,
		PlanRevisionFrom:   a.PlanRevision,
		PlanRevisionTo:     b.PlanRevision,
		EvidenceGenFrom:    a.EvidenceGeneration,
		EvidenceGenTo:      b.EvidenceGeneration,
		FromIdentityDigest: a.IdentityDigest,
		ToIdentityDigest:   b.IdentityDigest,
		ChangeKinds:        []string{},
		Metrics: MetricDelta{
			EstimateDelta: b.Interval.Estimate - a.Interval.Estimate,
			LowerDelta:    b.Interval.Lower - a.Interval.Lower,
			UpperDelta:    b.Interval.Upper - a.Interval.Upper,
			LevelFrom:     a.Interval.Level,
			LevelTo:       b.Interval.Level,
		},
	}
	c.ScopeEqual = a.PlanID == b.PlanID &&
		a.PlanRevision == b.PlanRevision &&
		a.TopologyRevision == b.TopologyRevision &&
		a.EvidenceGeneration == b.EvidenceGeneration &&
		a.Metric == b.Metric
	c.Comparable = a.PlanID == b.PlanID && a.PlanRevision == b.PlanRevision
	c.CoordinatesChanged = !c.ScopeEqual
	if c.CoordinatesChanged {
		c.ChangeKinds = append(c.ChangeKinds, KindCoordinates)
	}

	// Identity equality (prefer explicit digests; recompute if absent).
	aid, bid := a.IdentityDigest, b.IdentityDigest
	if aid == "" {
		aid, _ = a.Identity.Digest()
	}
	if bid == "" {
		bid, _ = b.Identity.Digest()
	}
	c.FromIdentityDigest, c.ToIdentityDigest = aid, bid
	c.Identical = aid != "" && aid == bid

	c.WindowsChanged = !windowsEqual(a.Identity.PreWindow, b.Identity.PreWindow) ||
		!windowsEqual(a.Identity.PostWindow, b.Identity.PostWindow)
	if c.WindowsChanged {
		c.ChangeKinds = append(c.ChangeKinds, KindWindows)
	}

	rulesA, _ := model.CanonicalDigest(a.Identity.Exclusions)
	rulesB, _ := model.CanonicalDigest(b.Identity.Exclusions)
	c.RulesChanged = rulesA != rulesB
	if c.RulesChanged {
		c.ChangeKinds = append(c.ChangeKinds, KindExclusionRules)
	}

	c.SampleSet = compareSampleSets(a, b)
	c.SampleSetChanged = c.SampleSet.Changed()
	if c.SampleSetChanged {
		c.ChangeKinds = append(c.ChangeKinds, KindSampleSet)
	}

	c.Estimator = compareEstimators(a, b)
	c.EstimatorChanged = c.Estimator.Changed()
	if c.EstimatorChanged {
		c.ChangeKinds = append(c.ChangeKinds, KindEstimator)
	}

	sort.Strings(c.ChangeKinds)
	c.Classification = classify(c)
	c.Summary = Explain(c)
	return c, nil
}

// CompareRecords compares two ledger records, carrying receipt revision
// numbers into the verdict.
func CompareRecords(a, b replay.Record) (*Comparison, error) {
	c, err := Compare(a.Result, b.Result)
	if err != nil {
		return nil, err
	}
	c.FromRevision = a.Receipt.Revision
	c.ToRevision = b.Receipt.Revision
	if c.FromIdentityDigest == "" {
		c.FromIdentityDigest = a.Receipt.IdentityDigest
	}
	if c.ToIdentityDigest == "" {
		c.ToIdentityDigest = b.Receipt.IdentityDigest
	}
	return c, nil
}

// Series compares consecutive records in issuance order. Records with equal
// identity (reused receipts) are skipped.
func Series(records []replay.Record) ([]*Comparison, error) {
	ordered := append([]replay.Record(nil), records...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].Receipt.Revision != ordered[j].Receipt.Revision {
			return ordered[i].Receipt.Revision < ordered[j].Receipt.Revision
		}
		return ordered[i].Receipt.CreatedAt < ordered[j].Receipt.CreatedAt
	})
	var out []*Comparison
	for i := 1; i < len(ordered); i++ {
		if ordered[i-1].Result.IdentityDigest == ordered[i].Result.IdentityDigest {
			continue
		}
		c, err := CompareRecords(ordered[i-1], ordered[i])
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

func classify(c *Comparison) string {
	if c.Identical {
		return ClassIdentical
	}
	switch {
	case c.SampleSetChanged && c.EstimatorChanged:
		return ClassMixed
	case c.SampleSetChanged:
		return ClassSampleSet
	case c.EstimatorChanged:
		return ClassEstimator
	case c.RulesChanged:
		return ClassExclusionRules
	case c.CoordinatesChanged || c.WindowsChanged:
		return ClassCoordinates
	default:
		return ClassUnclassified
	}
}

func compareSampleSets(a, b model.Attribution) *SampleSetDelta {
	d := &SampleSetDelta{
		FingerprintFrom: a.Sample.Fingerprint,
		FingerprintTo:   b.Sample.Fingerprint,
	}
	// Prefer the explicit manifest id sets when available.
	if len(a.Sample.IncludedEvidenceIDs) > 0 || len(b.Sample.IncludedEvidenceIDs) > 0 {
		d.IncludedCountFrom = len(a.Sample.IncludedEvidenceIDs)
		d.IncludedCountTo = len(b.Sample.IncludedEvidenceIDs)
		d.AddedEvidenceIDs = setDiff(b.Sample.IncludedEvidenceIDs, a.Sample.IncludedEvidenceIDs)
		d.RemovedEvidenceIDs = setDiff(a.Sample.IncludedEvidenceIDs, b.Sample.IncludedEvidenceIDs)
	} else {
		// Legacy projection: bucket membership/counts only; evidence id sets
		// are unavailable. Keep counts from buckets.
		d.IncludedCountFrom = bucketRowCount(a)
		d.IncludedCountTo = bucketRowCount(b)
	}
	d.NewExclusions = setDiffKeys(b.Excluded, a.Excluded)
	d.ResolvedExclusions = setDiffKeys(a.Excluded, b.Excluded)
	d.ChangedStrata = changedStrata(a.Buckets, b.Buckets)

	fpEqual := d.FingerprintFrom != "" && d.FingerprintFrom == d.FingerprintTo
	d.Equal = fpEqual &&
		len(d.AddedEvidenceIDs) == 0 && len(d.RemovedEvidenceIDs) == 0 &&
		len(d.NewExclusions) == 0 && len(d.ResolvedExclusions) == 0 &&
		len(d.ChangedStrata) == 0
	return d
}

func compareEstimators(a, b model.Attribution) *EstimatorDelta {
	fa := a.Identity.Estimator
	fb := b.Identity.Estimator
	if fa.Name == "" {
		fa = model.MethodRef{Name: a.Method, Version: a.MethodVersion}
	}
	if fb.Name == "" {
		fb = model.MethodRef{Name: b.Method, Version: b.MethodVersion}
	}
	d := &EstimatorDelta{From: fa, To: fb, ParameterChanges: []FieldChange{}}
	levelA := a.Identity.Confidence
	if levelA == 0 {
		levelA = a.Interval.Level
	}
	levelB := b.Identity.Confidence
	if levelB == 0 {
		levelB = b.Interval.Level
	}
	d.MethodChanged = fa.Name != fb.Name || fa.Version != fb.Version
	d.ConfidenceChanged = levelA != levelB
	d.IterationsChanged = a.Identity.BootstrapIterations != b.Identity.BootstrapIterations
	d.SeedChanged = a.Identity.Seed != b.Identity.Seed

	if d.MethodChanged {
		d.ParameterChanges = append(d.ParameterChanges, FieldChange{Field: "estimator", From: fa.String(), To: fb.String()})
	}
	if d.ConfidenceChanged {
		d.ParameterChanges = append(d.ParameterChanges, FieldChange{Field: "confidence", From: fmt.Sprintf("%g", a.Identity.Confidence), To: fmt.Sprintf("%g", b.Identity.Confidence)})
	}
	if d.IterationsChanged {
		d.ParameterChanges = append(d.ParameterChanges, FieldChange{Field: "bootstrap_iterations", From: fmt.Sprint(a.Identity.BootstrapIterations), To: fmt.Sprint(b.Identity.BootstrapIterations)})
	}
	if d.SeedChanged {
		d.ParameterChanges = append(d.ParameterChanges, FieldChange{Field: "seed", From: fmt.Sprint(a.Identity.Seed), To: fmt.Sprint(b.Identity.Seed)})
	}
	d.Equal = !d.MethodChanged && !d.ConfidenceChanged && !d.IterationsChanged && !d.SeedChanged
	return d
}

func windowsEqual(a, b model.Window) bool { return a.Start == b.Start && a.End == b.End }

func setDiff(to, from []string) []string {
	have := map[string]bool{}
	for _, x := range from {
		have[x] = true
	}
	out := []string{}
	seen := map[string]bool{}
	for _, x := range to {
		if !have[x] && !seen[x] {
			seen[x] = true
			out = append(out, x)
		}
	}
	sort.Strings(out)
	return out
}

func setDiffKeys(to, from map[string]string) []string {
	have := map[string]bool{}
	for k := range from {
		have[k] = true
	}
	out := []string{}
	for k := range to {
		if !have[k] {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

func changedStrata(a, b []model.Bucket) []string {
	old := map[string]model.Bucket{}
	for _, x := range a {
		old[x.Stratum] = x
	}
	newBuckets := map[string]model.Bucket{}
	out := []string{}
	seen := map[string]bool{}
	add := func(s string) {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	for _, x := range b {
		newBuckets[x.Stratum] = x
		o, ok := old[x.Stratum]
		if !ok {
			add(x.Stratum)
			continue
		}
		if o.TreatmentN != x.TreatmentN || o.ControlN != x.ControlN ||
			o.TreatmentSum != x.TreatmentSum || o.ControlSum != x.ControlSum ||
			o.Contaminated != x.Contaminated {
			add(x.Stratum)
		}
	}
	// Strata present in a but absent from b (e.g. a contamination strategy
	// removed their units entirely) are sample-set changes too.
	for _, x := range a {
		if _, ok := newBuckets[x.Stratum]; !ok {
			add(x.Stratum)
		}
	}
	sort.Strings(out)
	return out
}

func bucketRowCount(a model.Attribution) int {
	n := 0
	for _, b := range a.Buckets {
		n += b.TreatmentN + b.ControlN
	}
	return n
}

// Explain renders a concise operator-facing verdict.
func Explain(c *Comparison) string {
	switch c.Classification {
	case ClassIdentical:
		return "identical analysis identity and result"
	case ClassSampleSet:
		return fmt.Sprintf("revision differs by sample set: %d evidence rows added, %d removed, %d new exclusions, strata %v",
			len(c.SampleSet.AddedEvidenceIDs), len(c.SampleSet.RemovedEvidenceIDs), len(c.SampleSet.NewExclusions), c.SampleSet.ChangedStrata)
	case ClassEstimator:
		return fmt.Sprintf("revision differs by estimator: %s -> %s (delta estimate %+.6f)",
			c.Estimator.From.String(), c.Estimator.To.String(), c.Metrics.EstimateDelta)
	case ClassMixed:
		return fmt.Sprintf("revision differs in both sample set and estimator: sample deltas +%d/-%d rows; estimator %s -> %s; estimate delta %+.6f",
			len(c.SampleSet.AddedEvidenceIDs), len(c.SampleSet.RemovedEvidenceIDs),
			c.Estimator.From.String(), c.Estimator.To.String(), c.Metrics.EstimateDelta)
	case ClassExclusionRules:
		return "exclusion rules changed but the consumed sample set is unchanged"
	case ClassCoordinates:
		return "analysis coordinates (plan/topology/evidence generation/window) differ"
	default:
		return "revision identity differs"
	}
}
