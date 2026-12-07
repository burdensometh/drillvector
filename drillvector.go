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
	"drillvector/internal/localnet"
	"drillvector/internal/matching"
	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/planner"
	"drillvector/internal/processor"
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

// Local processor commit contracts. A Processor commits the logical request,
// the concrete attempt, the service result and the perturbation identity as
// one persistent receipt; same-attempt resends return the first evidence
// generation, changed content conflicts and a legitimate retry is an
// independent attempt.
type Processor = processor.Processor
type ProcessorReceipt = processor.Receipt
type ProcessorCommitReceipt = processor.CommitReceipt
type ProcessorCommand = processor.Command
type ProcessorRequest = processor.Request
type ProcessorResult = processor.ServiceResult
type ProcessorCaller = processor.Caller
type ProcessorCallFunc = processor.CallFunc
type ProcessorCallRequest = processor.CallRequest
type ProcessorLog = processor.Log
type ProcessorReceiptLog = processor.ReceiptLog
type ProcessorHooks = processor.Hooks
type ProcessorFaults = processor.Faults
type ProcessorConflictError = processor.ConflictError

const ProcessorReceiptFile = processor.ReceiptFileName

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

// Inner exposes the underlying observe store for internal adapters such as the
// processor.
func (s *EvidenceStore) Inner() *observe.Store { return s.store }

// NewEvidenceStoreFrom wraps an existing observe store.
func NewEvidenceStoreFrom(s *observe.Store) *EvidenceStore { return &EvidenceStore{s} }

func (s *EvidenceStore) Append(e Evidence) (EvidenceReceipt, error) { return s.store.Append(e) }
func (s *EvidenceStore) Snapshot() EvidenceSnapshot                 { return s.store.Snapshot() }
func (s *EvidenceStore) SnapshotAt(generation int64) (EvidenceSnapshot, error) {
	return s.store.SnapshotAt(generation)
}
func (s *EvidenceStore) ImportV1(r io.Reader, source string) (int, error) {
	return s.store.ImportV1(r, source)
}
func (s *EvidenceStore) Verify() error { return s.store.Verify() }

// NewProcessor creates an in-memory-receipt processor bound to the evidence
// store. Caller may be nil when every command carries its own Result.
func NewProcessor(store *EvidenceStore, caller ProcessorCaller, opts ...processor.Option) *Processor {
	return processor.NewMemory(store.Inner(), caller, opts...)
}

// OpenProcessor opens a durable processor whose receipt journal is at path
// and recovers committed receipts into the evidence store.
func OpenProcessor(path string, store *EvidenceStore, caller ProcessorCaller, opts ...processor.Option) (*Processor, error) {
	return processor.OpenFile(path, store.Inner(), caller, opts...)
}

// OpenProcessorDir opens receipts.v1.jsonl inside dir against the supplied
// evidence store.
func OpenProcessorDir(dir string, store *EvidenceStore, caller ProcessorCaller, opts ...processor.Option) (*Processor, error) {
	return processor.OpenDir(dir, store.Inner(), caller, opts...)
}

// OpenProcessorDirWithEvidence opens dir with both evidence.v2.jsonl and
// receipts.v1.jsonl.
func OpenProcessorDirWithEvidence(dir string, caller ProcessorCaller, opts ...processor.Option) (*Processor, error) {
	return processor.OpenDirWithEvidence(dir, caller, opts...)
}

// IsProcessorConflict reports whether err is a same-attempt content conflict.
func IsProcessorConflict(err error) bool { return processor.IsConflict(err) }

// NewHarnessProcessor wires a localnet harness as the service caller for a
// processor bound to the evidence store. Empty logPath means an in-memory
// receipt log; otherwise the durable journal is opened and recovered.
func NewHarnessProcessor(h *localnet.Harness, store *EvidenceStore, logPath string, opts ...processor.Option) (*Processor, error) {
	return processor.NewHarnessProcessor(h, store.Inner(), logPath, opts...)
}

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
