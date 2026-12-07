package model

import "strings"

// IdentitySchemaVersion is the version of the AnalysisIdentity shape. The
// identity is the attribution identity: two analyses of the same plan,
// topology and evidence generation share a receipt only when their complete
// identity (method version, parameters, random seed and exclusion rules) is
// identical.
const IdentitySchemaVersion = 1

// VersionV1 is the current major version of every built-in method and
// strategy registered by the attribution package.
const VersionV1 = "1"

// Built-in estimator (confidence-interval) family names. The legacy name is
// the exact Method string emitted by the frozen baseline engine; it remains
// reproducible through the registry and the old Options entry point.
const (
	EstimatorLegacyDiDBootstrap = "stratified-difference-in-differences-cluster-bootstrap"
	EstimatorClusterBootstrap   = "cluster-bootstrap"
	EstimatorClusterNormal      = "cluster-normal"
)

// Built-in contamination / exclusion strategy names.
const (
	StrategyNone             = "none"
	StrategyLegacyOverlap    = "legacy-overlap"
	StrategyTopologyExposure = "topology-exposure"
	StrategyOverlapPolicy    = "overlap-policy"
)

// MethodRef pins a versioned estimator or contamination strategy. An empty
// Version resolves to the registry's current default version for the name.
type MethodRef struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// String renders the stable name@version identity label.
func (r MethodRef) String() string {
	if r.Version == "" {
		return r.Name
	}
	return r.Name + "@" + r.Version
}

// ParseMethodRef splits a "name@version" label; an explicit version argument
// takes precedence over an embedded one.
func ParseMethodRef(label, version string) MethodRef {
	name, ver := label, version
	if v, ok := splitAtVersion(label); ok && version == "" {
		name, ver = v.name, v.version
	}
	if strings.HasPrefix(ver, "v") {
		ver = strings.TrimPrefix(ver, "v")
	}
	if ver == "" {
		ver = VersionV1
	}
	return MethodRef{Name: name, Version: ver}
}

type parsedRef struct{ name, version string }

func splitAtVersion(label string) (parsedRef, bool) {
	if i := strings.LastIndex(label, "@"); i > 0 && i+1 < len(label) {
		return parsedRef{name: label[:i], version: label[i+1:]}, true
	}
	return parsedRef{}, false
}

// ExclusionRules is the exact, normalized rule set that selects which evidence
// rows and units enter an analysis. Every field is part of the attribution
// identity: changing any one produces a comparable new revision even when
// the resulting sample set happens to be identical.
type ExclusionRules struct {
	// ExcludeUnassigned drops evidence rows whose unit is not assigned by the
	// plan. It is always enforced; recorded so the identity is self-describing.
	ExcludeUnassigned bool `json:"exclude_unassigned"`
	// ExcludeOverlap enables the frozen baseline overlap heuristic
	// (comma-tagged perturbation ids and plan overlap groups).
	ExcludeOverlap bool `json:"exclude_overlap"`
	// DeduplicateRetries keeps the first row per (unit, logical request).
	DeduplicateRetries bool `json:"deduplicate_retries"`
	// MinimumPerCohort is the minimum observation count required in each of
	// the four cohort/window cells for a stratum to be complete.
	MinimumPerCohort int `json:"minimum_per_cohort"`

	// Contamination is the versioned unit-exclusion strategy applied on top
	// of the row rules above.
	Contamination MethodRef `json:"contamination"`

	// MinExposureProbability is the topology-exposure threshold used by the
	// topology-exposure strategy (a unit whose maximum exposure reaches the
	// threshold is excluded). It also feeds the overlap-policy strategy.
	MinExposureProbability float64 `json:"min_exposure_probability"`
	// RejectAnyOverlap and AllowSamePerturbation / RequireEvidence parameterize
	// the overlap-policy strategy (see internal/contamination.Policy).
	RejectAnyOverlap      bool `json:"reject_any_overlap"`
	AllowSamePerturbation bool `json:"allow_same_perturbation"`
	RequireEvidence       bool `json:"require_evidence"`
}

// AnalysisIdentity is the complete, content-addressed identity of one
// attribution run. It covers the analysis coordinates (plan revision, topology
// revision, evidence generation, metric, windows) and every analysis input
// that can move the result: estimator name/version and its parameters
// (confidence level, bootstrap iterations, seed) and the exact exclusion
// rules (contamination strategy version, thresholds and row rules).
type AnalysisIdentity struct {
	SchemaVersion int `json:"schema_version"`

	PlanID             string `json:"plan_id"`
	PlanRevision       int64  `json:"plan_revision"`
	TopologyRevision   string `json:"topology_revision"`
	EvidenceGeneration int64  `json:"evidence_generation"`
	Metric             string `json:"metric"`
	PreWindow          Window `json:"pre_window"`
	PostWindow         Window `json:"post_window"`

	Estimator MethodRef `json:"estimator"`
	// Confidence is the effective confidence level (defaults normalized).
	Confidence float64 `json:"confidence"`
	// BootstrapIterations is the effective iteration count for stochastic
	// estimators (defaults normalized). It is recorded for every estimator so
	// parameter changes always mint a new revision.
	BootstrapIterations int `json:"bootstrap_iterations"`
	// Seed is the deterministic RNG seed. Deterministic analytic estimators
	// ignore it numerically, but it remains part of the identity.
	Seed int64 `json:"seed"`

	Exclusions ExclusionRules `json:"exclusions"`
}

// Digest returns the stable SHA-256 digest of the canonical identity JSON.
func (i AnalysisIdentity) Digest() (string, error) {
	return CanonicalDigest(i)
}

// DigestHex is the convenience form used in receipt keys; it returns an empty
// string only if canonical encoding fails (which cannot happen for this shape).
func (i AnalysisIdentity) DigestHex() string {
	d, err := i.Digest()
	if err != nil {
		return ""
	}
	return d
}

// ScopeDigest identifies the comparable revision series: the same plan
// revision pinned to the same topology revision and the same evidence
// generation (and metric). Analyses that differ only in method/parameters/
// seed/exclusion rules share a scope and are comparable revisions.
func (i AnalysisIdentity) ScopeDigest() (string, error) {
	return CanonicalDigest(struct {
		PlanID             string `json:"plan_id"`
		PlanRevision       int64  `json:"plan_revision"`
		TopologyRevision   string `json:"topology_revision"`
		EvidenceGeneration int64  `json:"evidence_generation"`
		Metric             string `json:"metric"`
	}{i.PlanID, i.PlanRevision, i.TopologyRevision, i.EvidenceGeneration, i.Metric})
}

// SampleGroup is one cohort/phase cell of the prepared sample set.
type SampleGroup struct {
	Stratum     string   `json:"stratum"`
	Cohort      Cohort   `json:"cohort"`
	Phase       string   `json:"phase"` // "pre" or "post"
	Count       int      `json:"count"`
	Sum         float64  `json:"sum"`
	Mean        float64  `json:"mean"`
	EvidenceIDs []string `json:"evidence_ids"`
}

// SampleManifest is the immutable record of exactly which evidence rows an
// analysis consumed. Its Fingerprint is the sample-set identity used by
// revision comparison to separate sample-set changes from estimator changes.
type SampleManifest struct {
	Fingerprint string `json:"fingerprint"`
	// IncludedEvidenceIDs is the sorted union of every consumed evidence row.
	IncludedEvidenceIDs []string `json:"included_evidence_ids"`
	// ExcludedEvidenceIDs is the sorted set of evidence ids recorded in
	// Attribution.Excluded.
	ExcludedEvidenceIDs []string      `json:"excluded_evidence_ids"`
	CompleteStrata      []string      `json:"complete_strata"`
	RejectedStrata      []string      `json:"rejected_strata"`
	Groups              []SampleGroup `json:"groups"`
}

// FingerprintInput is the canonical projection hashed for SampleManifest.
func (m SampleManifest) FingerprintInput() any {
	return struct {
		Included []string      `json:"included_evidence_ids"`
		Excluded []string      `json:"excluded_evidence_ids"`
		Complete []string      `json:"complete_strata"`
		Rejected []string      `json:"rejected_strata"`
		Groups   []SampleGroup `json:"groups"`
	}{m.IncludedEvidenceIDs, m.ExcludedEvidenceIDs, m.CompleteStrata, m.RejectedStrata, m.Groups}
}

// ComputeFingerprint fills the manifest fingerprint from its canonical content.
func (m *SampleManifest) ComputeFingerprint() error {
	d, err := CanonicalDigest(m.FingerprintInput())
	if err != nil {
		return err
	}
	m.Fingerprint = d
	return nil
}

// ContentDigest returns the deterministic digest of an attribution result,
// excluding the wall-clock CreatedAt metadata and the self-referential Digest
// field. Identical analysis inputs therefore produce identical content
// digests even across processes and wall-clock runs, which is what makes
// receipt reuse and old-method recomputation verifiable.
func (a Attribution) ContentDigest() (string, error) {
	copy := a
	copy.Digest = ""
	copy.CreatedAt = 0
	return CanonicalDigest(copy)
}
