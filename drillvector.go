// Package drillvector exposes the stable, embeddable contracts of the local
// experiment engine. Storage and HTTP adapters remain in internal packages;
// this package deliberately exports value types and deterministic operations
// that an operator-side verifier can call without sharing mutable state.
package drillvector

import (
	"io"

	"drillvector/internal/attribution"
	"drillvector/internal/clock"
	"drillvector/internal/contamination"
	"drillvector/internal/evaluation"
	"drillvector/internal/intervals"
	"drillvector/internal/matching"
	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/planner"
	"drillvector/internal/replay"
	"drillvector/internal/revision"
	"drillvector/internal/stats"
	"drillvector/internal/topology"
)

type Service = model.Service
type Dependency = model.Dependency
type TopologySnapshot = model.TopologySnapshot
type Perturbation = model.Perturbation
type PerturbationKind = model.PerturbationKind
type Cohort = model.Cohort
type Assignment = model.Assignment
type Plan = model.Plan
type PlanState = model.PlanState
type Evidence = model.Evidence
type EvidenceKind = model.EvidenceKind
type EvidenceSnapshot = model.EvidenceSnapshot
type Window = model.Window
type Bucket = model.Bucket
type Interval = model.Interval
type Attribution = model.Attribution
type ReplayReceipt = model.ReplayReceipt

type Unit = planner.Unit
type Draft = planner.Draft
type AnalysisOptions = attribution.Options
type PreparedSample = attribution.PreparedSample

type EvidenceReceipt = observe.Receipt
type TaggedInterval = intervals.Tagged
type ClockAnchor = clock.Anchor
type ClockBound = clock.Bound
type ClockVersion = clock.Version
type Exposure = contamination.Exposure
type ContaminationDecision = contamination.Decision
type ContaminationPolicy = contamination.Policy
type Covariate = matching.Covariate
type MatchPair = matching.Pair
type MatchWeights = matching.Weights

// Identity and revision-contract aliases.
type AnalysisIdentity = model.AnalysisIdentity
type MethodRef = model.MethodRef
type ExclusionRules = model.ExclusionRules
type SampleManifest = model.SampleManifest
type SampleGroup = model.SampleGroup
type RevisionComparison = revision.Comparison
type SampleSetDelta = revision.SampleSetDelta
type EstimatorDelta = revision.EstimatorDelta
type FieldChange = revision.FieldChange

// Receipt ledger and method registry aliases.
type ReplayLedger = replay.Ledger
type ReplayRecord = replay.Record
type Estimator = attribution.Estimator
type EstimatorFunc = attribution.EstimatorFunc
type EstimatorRegistry = attribution.EstimatorRegistry
type Strategy = attribution.Strategy
type StrategyRegistry = attribution.StrategyRegistry
type UnitExcluder = attribution.UnitExcluder

// Parallel evaluation aliases.
type EvaluationVariant = evaluation.Variant
type EvaluationMatrix = evaluation.Matrix
type EvaluationRunner = evaluation.Runner
type Decomposition = evaluation.Decomposition

// Method/strategy identity constants.
const (
	EstimatorLegacyDiDBootstrap = model.EstimatorLegacyDiDBootstrap
	EstimatorClusterBootstrap   = model.EstimatorClusterBootstrap
	EstimatorClusterNormal      = model.EstimatorClusterNormal

	StrategyNone             = model.StrategyNone
	StrategyLegacyOverlap    = model.StrategyLegacyOverlap
	StrategyTopologyExposure = model.StrategyTopologyExposure
	StrategyOverlapPolicy    = model.StrategyOverlapPolicy
	MethodVersionV1          = model.VersionV1
	IdentitySchemaVersion    = model.IdentitySchemaVersion

	RevisionIdentical      = revision.ClassIdentical
	RevisionCoordinates    = revision.ClassCoordinates
	RevisionExclusionRules = revision.ClassExclusionRules
	RevisionSampleSet      = revision.ClassSampleSet
	RevisionEstimator      = revision.ClassEstimator
	RevisionMixed          = revision.ClassMixed
)

const (
	Latency         PerturbationKind = model.Latency
	ErrorRate       PerturbationKind = model.ErrorRate
	Unavailable     PerturbationKind = model.Unavailable
	Treatment       Cohort           = model.Treatment
	Control         Cohort           = model.Control
	PlanDraft       PlanState        = model.PlanDraft
	PlanScheduled   PlanState        = model.PlanScheduled
	PlanRunning     PlanState        = model.PlanRunning
	PlanSealed      PlanState        = model.PlanSealed
	PlanCancelled   PlanState        = model.PlanCancelled
	RequestEvidence EvidenceKind     = model.RequestEvidence
	FaultEvidence   EvidenceKind     = model.FaultEvidence
	ClockEvidence   EvidenceKind     = model.ClockEvidence
)

func NewTopology(services []Service, edges []Dependency, createdAt int64) (TopologySnapshot, error) {
	g, err := topology.New(services, edges, createdAt)
	if err != nil {
		return TopologySnapshot{}, err
	}
	if err := g.ValidateTraffic(); err != nil {
		return TopologySnapshot{}, err
	}
	return g.Snapshot(), nil
}
func TopologyExposure(snapshot TopologySnapshot, target string) (map[string]float64, error) {
	g, err := topology.FromSnapshot(snapshot)
	if err != nil {
		return nil, err
	}
	return g.Exposure(target, 1e-10, 1000)
}
func TopologyPaths(snapshot TopologySnapshot, source, target string, limit int) ([][]string, error) {
	g, err := topology.FromSnapshot(snapshot)
	if err != nil {
		return nil, err
	}
	return g.PathContributions(source, target, limit)
}

func BuildPlan(d Draft, snapshot TopologySnapshot, createdAt int64) (Plan, error) {
	g, err := topology.FromSnapshot(snapshot)
	if err != nil {
		return Plan{}, err
	}
	return planner.Build(d, g, createdAt)
}
func ValidatePlanBalance(p Plan) error    { return planner.ValidateBalance(p) }
func PlanOverlapGroups(p Plan) [][]string { return planner.OverlapGroups(p) }

type EvidenceStore struct{ store *observe.Store }

func NewEvidenceStore() *EvidenceStore { return &EvidenceStore{observe.NewMemory()} }
func OpenEvidenceStore(path string) (*EvidenceStore, error) {
	s, err := observe.Open(path)
	if err != nil {
		return nil, err
	}
	return &EvidenceStore{s}, nil
}
func (s *EvidenceStore) Append(e Evidence) (EvidenceReceipt, error) { return s.store.Append(e) }
func (s *EvidenceStore) Snapshot() EvidenceSnapshot                 { return s.store.Snapshot() }
func (s *EvidenceStore) SnapshotAt(generation int64) (EvidenceSnapshot, error) {
	return s.store.SnapshotAt(generation)
}
func (s *EvidenceStore) ImportV1(r io.Reader, source string) (int, error) {
	return s.store.ImportV1(r, source)
}
func (s *EvidenceStore) Verify() error { return s.store.Verify() }

func Analyze(snapshot TopologySnapshot, plan Plan, evidence EvidenceSnapshot, opts AnalysisOptions) (Attribution, error) {
	g, err := topology.FromSnapshot(snapshot)
	if err != nil {
		return Attribution{}, err
	}
	return (&attribution.Engine{Graph: g}).Analyze(plan, evidence, opts)
}
func IndependentReference(plan Plan, evidence EvidenceSnapshot, pre, post Window) (float64, error) {
	return attribution.IndependentReference(plan, evidence, pre, post)
}

type ClockMapper struct{ mapper *clock.Mapper }

func NewClockMapper() *ClockMapper { return &ClockMapper{clock.New()} }
func (m *ClockMapper) Add(anchors []ClockAnchor, createdAt int64) (ClockVersion, error) {
	return m.mapper.Add(anchors, createdAt)
}
func (m *ClockMapper) Map(version int64, source string, mono int64) (ClockBound, error) {
	return m.mapper.Map(version, source, mono)
}
func (m *ClockMapper) Improved(oldVersion, newVersion int64, source string, points []int64) (bool, error) {
	return m.mapper.Improved(oldVersion, newVersion, source, points)
}

func PartitionIntervals(in []TaggedInterval) ([]TaggedInterval, error) {
	return intervals.Partition(in)
}
func SubtractIntervals(base Window, cuts []Window) ([]Window, error) {
	return intervals.Subtract(base, cuts)
}
func IntervalCoverage(base Window, observed []Window) (float64, error) {
	return intervals.Coverage(base, observed)
}

func DeriveContamination(snapshot TopologySnapshot, plan Plan, evidence EvidenceSnapshot, policy ContaminationPolicy) (map[string]ContaminationDecision, error) {
	g, err := topology.FromSnapshot(snapshot)
	if err != nil {
		return nil, err
	}
	exposures, err := (&contamination.Tracker{Graph: g}).Derive(plan, evidence)
	if err != nil {
		return nil, err
	}
	return contamination.Evaluate(exposures, policy), nil
}
func MatchCohorts(plan Plan, covariates []Covariate, weights MatchWeights, maxDistance float64) ([]MatchPair, error) {
	return matching.PairAssignments(plan, covariates, weights, maxDistance)
}

func DifferenceInDifferences(treatmentPre, treatmentPost, controlPre, controlPost []float64) (float64, error) {
	return stats.DifferenceInDifferences(treatmentPre, treatmentPost, controlPre, controlPost)
}
func CanonicalDigest(v any) (string, error)       { return model.CanonicalDigest(v) }
func NormalizeMetric(name string) (string, error) { return model.NormalizeMetric(name) }

// ---- Attribution identity, receipt reuse and revision comparison ----

// ResolveIdentity normalizes opts and returns the complete attribution
// identity together with its stable digest. The digest is the receipt-reuse
// key for the (plan, topology, evidence generation) scope.
func ResolveIdentity(plan Plan, evidence EvidenceSnapshot, opts AnalysisOptions) (AnalysisIdentity, string, error) {
	return attribution.IdentityOf(plan, evidence, opts)
}

// IdentityDigest returns the canonical digest of an identity.
func IdentityDigest(id AnalysisIdentity) (string, error) { return id.Digest() }

// CompareRevisions classifies the difference between two attributions as a
// sample-set change, an estimator change, or both, with id-level deltas.
func CompareRevisions(a, b Attribution) (*RevisionComparison, error) {
	return revision.Compare(a, b)
}

// NewReplayLedger creates an identity-keyed replay ledger.
func NewReplayLedger() *ReplayLedger { return replay.NewLedger() }

// ReplayAnalyze runs an analysis through a ledger using a topology snapshot
// rather than a loaded graph. Identical analysis inputs reuse the receipt;
// any identity change records a new comparable revision.
func ReplayAnalyze(ledger *ReplayLedger, snapshot TopologySnapshot, plan Plan, evidence EvidenceSnapshot, opts AnalysisOptions, at int64) (ReplayRecord, error) {
	g, err := topology.FromSnapshot(snapshot)
	if err != nil {
		return ReplayRecord{}, err
	}
	return ledger.Recompute(&attribution.Engine{Graph: g}, plan, evidence, opts, at)
}

// AnalyzeWithRegistries runs an analysis with caller-supplied method and
// strategy catalogs (nil catalogs select the built-in strict registries).
func AnalyzeWithRegistries(snapshot TopologySnapshot, plan Plan, evidence EvidenceSnapshot, opts AnalysisOptions, estimators *EstimatorRegistry, strategies *StrategyRegistry) (Attribution, error) {
	g, err := topology.FromSnapshot(snapshot)
	if err != nil {
		return Attribution{}, err
	}
	return (&attribution.Engine{Graph: g, Estimators: estimators, Strategies: strategies}).Analyze(plan, evidence, opts)
}

// DefaultEstimatorRegistry exposes the built-in versioned CI methods.
func DefaultEstimatorRegistry() *EstimatorRegistry { return attribution.DefaultEstimatorRegistry() }

// DefaultStrategyRegistry exposes the built-in versioned contamination rules.
func DefaultStrategyRegistry() *StrategyRegistry { return attribution.DefaultStrategyRegistry() }

// EvaluateVariants runs an ordered matrix of analysis variants against one
// frozen scope through a fresh identity-keyed ledger and compares every
// variant to the first (baseline) variant. It returns the matrix and the
// ledger so callers can exercise receipt reuse and revision history.
func EvaluateVariants(snapshot TopologySnapshot, plan Plan, evidence EvidenceSnapshot, variants []EvaluationVariant, parallel bool) (*EvaluationMatrix, *ReplayLedger, error) {
	g, err := topology.FromSnapshot(snapshot)
	if err != nil {
		return nil, nil, err
	}
	ledger := replay.NewLedger()
	runner := evaluation.NewRunner(&attribution.Engine{Graph: g}, ledger)
	var matrix *EvaluationMatrix
	if parallel {
		matrix, err = runner.RunParallel(plan, evidence, variants, 0, model.NowUnixNano())
	} else {
		matrix, err = runner.Run(plan, evidence, variants, 0, model.NowUnixNano())
	}
	if err != nil {
		return nil, ledger, err
	}
	return matrix, ledger, nil
}

// DecomposeAnalysis splits the point-estimate delta between two option sets
// into sample-set and estimator components via cross-evaluation.
func DecomposeAnalysis(snapshot TopologySnapshot, plan Plan, evidence EvidenceSnapshot, from, to AnalysisOptions) (*Decomposition, error) {
	g, err := topology.FromSnapshot(snapshot)
	if err != nil {
		return nil, err
	}
	return evaluation.Decompose(&attribution.Engine{Graph: g}, plan, evidence, from, to)
}
