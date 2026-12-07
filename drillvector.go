// Package drillvector exposes the stable, embeddable contracts of the local
// experiment engine. Storage and HTTP adapters remain in internal packages;
// this package deliberately exports value types and deterministic operations
// that an operator-side verifier can call without sharing mutable state.
package drillvector

import (
	"io"

	"drillvector/internal/attribution"
	"drillvector/internal/baseline"
	"drillvector/internal/clock"
	"drillvector/internal/contamination"
	"drillvector/internal/intervals"
	"drillvector/internal/matching"
	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/planner"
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

type BaselineReference = baseline.Reference
type CorrectionBucket = baseline.CorrectionBucket
type CorrectionReport = baseline.CorrectionReport
type CorrectionRecord = baseline.Record
type CorrectionLedger = baseline.Ledger

type Unit = planner.Unit
type Draft = planner.Draft
type AnalysisOptions = attribution.Options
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

const (
	BaselineCorrectable   = baseline.StatusCorrectable
	BaselineUncorrectable = baseline.StatusUncorrectable

	BaselineReasonPerturbed                = baseline.ReasonBaselinePerturbed
	BaselineReasonCoverage                 = baseline.ReasonBaselineCoverage
	BaselineReasonInsufficientObservations = baseline.ReasonInsufficientObservations
)

func NewBaselineReference(id, topologyRevision, serviceID, metric string, pre, post Window, minimumSamples int) (BaselineReference, error) {
	return baseline.NewReference(id, topologyRevision, serviceID, metric, pre, post, minimumSamples)
}
func NewCorrectionLedger() *CorrectionLedger { return baseline.NewLedger() }

// CorrectAgainstBaseline decomposes a frozen evidence generation into common
// drift (measured by the unperturbed reference service) and per-bucket residual
// changes. Uncorrectable buckets carry an explicit reason and never borrow
// evidence from another service or window.
func CorrectAgainstBaseline(snapshot TopologySnapshot, plan Plan, evidence EvidenceSnapshot, ref BaselineReference, attributionDigest string, excluded map[string]string, createdAt int64) (CorrectionReport, error) {
	g, err := topology.FromSnapshot(snapshot)
	if err != nil {
		return CorrectionReport{}, err
	}
	return (&baseline.Corrector{Graph: g, Reference: ref}).Correct(plan, evidence, attributionDigest, excluded, createdAt)
}

// RecomputeBaselineCorrection reruns a stored correction revision and fails
// unless its buckets and exclusion reasons reproduce bit for bit.
func RecomputeBaselineCorrection(snapshot TopologySnapshot, plan Plan, evidence EvidenceSnapshot, ref BaselineReference, stored CorrectionRecord) (CorrectionReport, error) {
	g, err := topology.FromSnapshot(snapshot)
	if err != nil {
		return CorrectionReport{}, err
	}
	return baseline.Recompute(&baseline.Corrector{Graph: g, Reference: ref}, plan, evidence, stored)
}
