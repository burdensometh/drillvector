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
	"drillvector/internal/intervals"
	"drillvector/internal/matching"
	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/planner"
	"drillvector/internal/stats"
	"drillvector/internal/topology"
	"drillvector/internal/waves"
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

// Wave rollout contracts (gradual perturbation across processing units).
type Wave = waves.Wave
type WaveFact = waves.Fact
type WaveFactType = waves.FactType
type WaveStatus = waves.Status
type WaveBook = waves.Book
type WaveBookSnapshot = waves.BookSnapshot
type WaveReceipt = waves.Receipt
type WaveAnchor = waves.Anchor
type WaveSpec = waves.Spec
type WaveOptions = waves.Options
type WaveResult = waves.Result
type WaveReport = waves.Report
type WaveCounts = waves.Counts
type WaveLedger = waves.Ledger
type WaveLedgerRecord = waves.Record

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

	WaveDeclared  WaveStatus = waves.StatusDeclared
	WaveStarted   WaveStatus = waves.StatusStarted
	WaveCompleted WaveStatus = waves.StatusCompleted
	WaveAborted   WaveStatus = waves.StatusAborted

	WaveFactDeclared    WaveFactType = waves.FactDeclared
	WaveFactStarted     WaveFactType = waves.FactStarted
	WaveFactUnitStarted WaveFactType = waves.FactUnitStarted
	WaveFactEnded       WaveFactType = waves.FactEnded
	WaveFactAborted     WaveFactType = waves.FactAborted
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

// NewWaveBook creates an in-memory immutable wave fact book.
func NewWaveBook() *WaveBook { return waves.NewBook() }

// OpenWaveBook opens (or creates) a checksummed wave fact JSONL journal.
func OpenWaveBook(path string) (*WaveBook, error) { return waves.OpenBook(path) }

// NewWaveBookFromSpecs materializes wave specs as an immutable fact book.
func NewWaveBookFromSpecs(specs []WaveSpec, source string) (*WaveBook, error) {
	return waves.NewBookFromSpecs(specs, source)
}

// ResolveWaves reconstructs the ordered wave timeline with actual start/end
// boundaries and evidence anchors from pinned fact and evidence snapshots.
func ResolveWaves(book WaveBookSnapshot, evidence EvidenceSnapshot) ([]Wave, error) {
	return waves.Resolve(book, evidence)
}

// AnalyzeWaves runs per-wave before/after attribution with the cumulative
// exposure cohort rules. The report pins both the wave book generation/digest
// and the evidence generation/digest and carries a deterministic digest.
func AnalyzeWaves(plan Plan, book WaveBookSnapshot, evidence EvidenceSnapshot, opts WaveOptions) (*WaveReport, error) {
	return waves.Analyze(plan, book, evidence, opts)
}

// AnalyzeWavesWithTopology is AnalyzeWaves with a topology revision pin.
func AnalyzeWavesWithTopology(snapshot TopologySnapshot, plan Plan, book WaveBookSnapshot, evidence EvidenceSnapshot, opts WaveOptions) (*WaveReport, error) {
	g, err := topology.FromSnapshot(snapshot)
	if err != nil {
		return nil, err
	}
	return (&waves.Engine{Graph: g}).Analyze(plan, book, evidence, opts)
}

// NewWaveLedger creates an append-only wave report history.
func NewWaveLedger() *WaveLedger { return waves.NewLedger() }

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
