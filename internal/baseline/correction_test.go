package baseline

import (
	"math"
	"testing"

	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/planner"
	"drillvector/internal/scenario"
	"drillvector/internal/topology"
)

const (
	t0    int64 = 1_000
	span        = 100
	preS        = t0
	preE        = t0 + span
	postS       = t0 + span
	postE       = t0 + 2*span
)

type fixture struct {
	graph *topology.Graph
	plan  model.Plan
	store *observe.Store
	ref   Reference
}

// buildFixture creates a two-service topology (entry -> reference service) and
// a four-unit plan on entry with one perturbation on entry. The reference
// service hosts no experiment units and stays unperturbed.
func buildFixture(t *testing.T) fixture {
	t.Helper()
	services := []model.Service{
		{ID: "entry", Zone: "z1", Class: "api", Capacity: 100},
		{ID: "bench", Zone: "z1", Class: "api", Capacity: 100},
	}
	edges := []model.Dependency{{From: "entry", To: "bench", Weight: 0.5, SampleSize: 100, ObservedAt: t0 - 1}}
	g, err := topology.New(services, edges, t0-1)
	if err != nil {
		t.Fatal(err)
	}
	units := []planner.Unit{
		{ID: "u1", ServiceID: "entry", Zone: "z1", Class: "api"},
		{ID: "u2", ServiceID: "entry", Zone: "z1", Class: "api"},
		{ID: "u3", ServiceID: "entry", Zone: "z1", Class: "api"},
		{ID: "u4", ServiceID: "entry", Zone: "z1", Class: "api"},
	}
	draft := planner.Draft{ID: "drill-1", TopologyRevision: g.Revision(), Seed: 11, Start: t0, End: postE, Metric: "latency_ms", Units: units, TreatmentFraction: 0.5, Perturbations: []model.Perturbation{{ID: "p1", ServiceID: "entry", Kind: model.Latency, Magnitude: 10, Start: postS, End: postE}}}
	plan, err := planner.Build(draft, g, t0-2)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := NewReference("bench-ref", g.Revision(), "bench", "latency_ms", model.Window{Start: preS, End: preE}, model.Window{Start: postS, End: postE}, 2)
	if err != nil {
		t.Fatal(err)
	}
	return fixture{graph: g, plan: plan, store: observe.NewMemory(), ref: ref}
}

func req(store *observe.Store, seq uint64, id, service, unit string, at int64, value float64, pid string) {
	e := model.Evidence{ID: id, Source: "src-" + service, Sequence: seq, ObservedAt: at, EventTime: at, Kind: model.RequestEvidence, ServiceID: service, UnitID: unit, LogicalRequest: id, Attempt: 1, Metric: "latency_ms", Value: value, Success: true, PerturbationID: pid}
	if _, err := store.Append(e); err != nil {
		panic(err)
	}
}

// fillCohorts emits two observations per cohort/window at the given means.
func fillCohorts(store *observe.Store, plan model.Plan, tPre, tPost, cPre, cPost float64) {
	assign := planner.AssignmentMap(plan)
	var treatment, control []string
	for id, a := range assign {
		if a.Cohort == model.Treatment {
			treatment = append(treatment, id)
		} else {
			control = append(control, id)
		}
	}
	seq := uint64(0)
	emit := func(units []string, phase string, at int64, value float64, pid string) {
		for _, u := range units {
			seq++
			req(store, seq, "e-"+phase+"-"+u+"-"+string(rune('0'+seq)), "entry", u, at, value, pid)
		}
	}
	emit(treatment, "pre", preS+1, tPre, "")
	emit(treatment, "pre", preS+2, tPre+1, "")
	emit(control, "pre", preS+3, cPre, "")
	emit(control, "pre", preS+4, cPre+1, "")
	emit(treatment, "post", postS+1, tPost, "p1")
	emit(treatment, "post", postS+2, tPost+1, "p1")
	emit(control, "post", postS+3, cPost, "")
	emit(control, "post", postS+4, cPost+1, "")
}

func fillBaseline(store *observe.Store, pre, post float64, perturb bool) {
	pid := ""
	if perturb {
		pid = "p1"
	}
	req(store, 901, "b-pre-1", "bench", "bench-unit", preS+10, pre, "")
	req(store, 902, "b-pre-2", "bench", "bench-unit", preS+11, pre+1, "")
	req(store, 903, "b-post-1", "bench", "bench-unit", postS+10, post, pid)
	req(store, 904, "b-post-2", "bench", "bench-unit", postS+11, post+1, pid)
}

func TestCorrectDecomposesCommonDriftAndResidual(t *testing.T) {
	f := buildFixture(t)
	// Shared background lift of +5 appears in the baseline and both cohorts.
	fillBaseline(f.store, 20, 25, false)
	// Treatment additionally carries a +8 perturbation effect on top of drift.
	fillCohorts(f.store, f.plan, 40, 53, 30, 35)
	c := &Corrector{Graph: f.graph, Reference: f.ref}
	report, err := c.Correct(f.plan, f.store.Snapshot(), "attr-digest", nil, t0)
	if err != nil {
		t.Fatal(err)
	}
	if report.Correctable != 1 || report.Uncorrectable != 0 {
		t.Fatalf("correctable=%d uncorrectable=%d", report.Correctable, report.Uncorrectable)
	}
	b := report.Buckets[0]
	if b.Status != StatusCorrectable {
		t.Fatalf("status=%s reason=%s", b.Status, b.Reason)
	}
	if math.Abs(b.CommonDrift-5) > 1e-9 {
		t.Fatalf("common drift=%f want 5", b.CommonDrift)
	}
	if math.Abs(b.TreatmentRawChange-13) > 1e-9 {
		t.Fatalf("treatment raw change=%f want 13", b.TreatmentRawChange)
	}
	if math.Abs(b.ControlRawChange-5) > 1e-9 {
		t.Fatalf("control raw change=%f want 5", b.ControlRawChange)
	}
	if math.Abs(b.TreatmentResidual-8) > 1e-9 {
		t.Fatalf("treatment residual=%f want 8", b.TreatmentResidual)
	}
	if math.Abs(b.ControlResidual-0) > 1e-9 {
		t.Fatalf("control residual=%f want 0", b.ControlResidual)
	}
	// Residual DiD must equal the raw difference-in-differences exactly.
	rawDiD := b.TreatmentRawChange - b.ControlRawChange
	if math.Abs(b.ResidualDifferenceInDifferences-rawDiD) > 1e-9 {
		t.Fatalf("residual DiD=%f raw DiD=%f", b.ResidualDifferenceInDifferences, rawDiD)
	}
	if math.Abs(report.ResidualEffect-rawDiD) > 1e-9 {
		t.Fatalf("residual effect=%f want %f", report.ResidualEffect, rawDiD)
	}
	if len(b.BaselineEvidenceIDs) != 4 {
		t.Fatalf("baseline evidence ids=%v", b.BaselineEvidenceIDs)
	}
	// The report pins every frozen revision.
	if report.TopologyRevision != f.graph.Revision() || report.Reference.TopologyRevision != f.graph.Revision() {
		t.Fatal("topology revision not pinned")
	}
	if report.EvidenceGeneration != f.store.Snapshot().Generation || report.AttributionDigest != "attr-digest" {
		t.Fatal("identity fields not pinned")
	}
	if report.Digest == "" {
		t.Fatal("report must be content-addressed")
	}
}

func TestPerturbedBaselineIsUncorrectable(t *testing.T) {
	f := buildFixture(t)
	fillBaseline(f.store, 20, 25, true)
	fillCohorts(f.store, f.plan, 40, 53, 30, 35)
	report, err := (&Corrector{Graph: f.graph, Reference: f.ref}).Correct(f.plan, f.store.Snapshot(), "", nil, t0)
	if err != nil {
		t.Fatal(err)
	}
	b := report.Buckets[0]
	if b.Status != StatusUncorrectable || b.Reason != ReasonBaselinePerturbed {
		t.Fatalf("status=%s reason=%s", b.Status, b.Reason)
	}
	if b.CommonDrift != 0 || b.TreatmentResidual != 0 || b.ControlResidual != 0 || b.ResidualDifferenceInDifferences != 0 {
		t.Fatalf("drift fields must stay zero on uncorrectable bucket: %+v", b)
	}
	if len(b.PerturbationIDs) != 1 || b.PerturbationIDs[0] != "p1" {
		t.Fatalf("perturbation ids=%v", b.PerturbationIDs)
	}
	if report.ResidualEffect != 0 || report.Correctable != 0 || report.Uncorrectable != 1 {
		t.Fatalf("report summary wrong: %+v", report)
	}
}

func TestBaselineCoverageGapIsUncorrectableAndDoesNotBorrow(t *testing.T) {
	f := buildFixture(t)
	// Only one pre-window baseline sample: below the minimum of two.
	req(f.store, 901, "b-pre-1", "bench", "bench-unit", preS+10, 20, "")
	req(f.store, 903, "b-post-1", "bench", "bench-unit", postS+10, 25, "")
	req(f.store, 904, "b-post-2", "bench", "bench-unit", postS+11, 26, "")
	fillCohorts(f.store, f.plan, 40, 53, 30, 35)
	report, err := (&Corrector{Graph: f.graph, Reference: f.ref}).Correct(f.plan, f.store.Snapshot(), "", nil, t0)
	if err != nil {
		t.Fatal(err)
	}
	b := report.Buckets[0]
	if b.Status != StatusUncorrectable || b.Reason != ReasonBaselineCoverage {
		t.Fatalf("status=%s reason=%s", b.Status, b.Reason)
	}
	if b.CommonDrift != 0 {
		t.Fatal("must not estimate drift from an under-covered window")
	}
	// Extra baseline evidence outside the pinned windows must not be borrowed.
	req(f.store, 905, "b-elsewhere", "bench", "bench-unit", postE+50, 99, "")
	report2, err := (&Corrector{Graph: f.graph, Reference: f.ref}).Correct(f.plan, f.store.Snapshot(), "", nil, t0)
	if err != nil {
		t.Fatal(err)
	}
	if report2.Buckets[0].Reason != ReasonBaselineCoverage || report2.Buckets[0].CommonDrift != 0 {
		t.Fatalf("out-of-window evidence must not fill coverage: %+v", report2.Buckets[0])
	}
}

func TestInsufficientCohortObservationsIsItsOwnReason(t *testing.T) {
	f := buildFixture(t)
	fillBaseline(f.store, 20, 25, false)
	// Single treatment post sample only.
	req(f.store, 1, "e-only", "entry", treatmentUnit(t, f.plan), postS+1, 50, "p1")
	report, err := (&Corrector{Graph: f.graph, Reference: f.ref}).Correct(f.plan, f.store.Snapshot(), "", nil, t0)
	if err != nil {
		t.Fatal(err)
	}
	b := report.Buckets[0]
	if b.Status != StatusUncorrectable || b.Reason != ReasonInsufficientObservations {
		t.Fatalf("status=%s reason=%s", b.Status, b.Reason)
	}
	if b.CommonDrift != 0 {
		t.Fatal("insufficient cohort bucket must not carry a drift subtraction")
	}
}

func TestReferenceValidationAndIdentity(t *testing.T) {
	g := buildFixture(t).graph
	if _, err := NewReference("", g.Revision(), "bench", "latency_ms", model.Window{Start: preS, End: preE}, model.Window{Start: postS, End: postE}, 2); err == nil {
		t.Fatal("expected id validation error")
	}
	if _, err := NewReference("r", g.Revision(), "ghost", "latency_ms", model.Window{Start: preS, End: preE}, model.Window{Start: postS, End: postE}, 2); err != nil {
		t.Fatalf("unknown service is checked at Correct time, got construction error: %v", err)
	}
	if _, err := NewReference("r", g.Revision(), "bench", "latency_ms", model.Window{Start: postS, End: postE}, model.Window{Start: postS, End: postE}, 2); err == nil {
		t.Fatal("expected overlapping window error")
	}
	r1, err := NewReference("r", g.Revision(), "bench", "latency_ms", model.Window{Start: preS, End: preE}, model.Window{Start: postS, End: postE}, 2)
	if err != nil {
		t.Fatal(err)
	}
	r2, _ := NewReference("r", g.Revision(), "bench", "latency_ms", model.Window{Start: preS, End: preE}, model.Window{Start: postS, End: postE + 1}, 2)
	if r1.Digest == r2.Digest {
		t.Fatal("different windows must freeze different reference digests")
	}
	if r1.Digest == "" {
		t.Fatal("frozen reference must carry a digest")
	}
}

func TestCorrectRejectsMismatchedRevisionsAndMetric(t *testing.T) {
	f := buildFixture(t)
	fillBaseline(f.store, 20, 25, false)
	fillCohorts(f.store, f.plan, 40, 53, 30, 35)
	wrongRef, _ := NewReference("r", f.graph.Revision(), "bench", "error_rate", f.ref.PreWindow, f.ref.PostWindow, 2)
	if _, err := (&Corrector{Graph: f.graph, Reference: wrongRef}).Correct(f.plan, f.store.Snapshot(), "", nil, t0); err == nil {
		t.Fatal("expected metric mismatch error")
	}
	otherGraph, _ := topology.New([]model.Service{{ID: "a", Zone: "z", Class: "c", Capacity: 1}, {ID: "b", Zone: "z", Class: "c", Capacity: 1}}, nil, t0)
	wrongTopo, _ := NewReference("r", otherGraph.Revision(), "bench", "latency_ms", f.ref.PreWindow, f.ref.PostWindow, 2)
	if _, err := (&Corrector{Graph: f.graph, Reference: wrongTopo}).Correct(f.plan, f.store.Snapshot(), "", nil, t0); err == nil {
		t.Fatal("expected topology revision mismatch error")
	}
	unknownSvc, _ := NewReference("r", f.graph.Revision(), "ghost", "latency_ms", f.ref.PreWindow, f.ref.PostWindow, 2)
	if _, err := (&Corrector{Graph: f.graph, Reference: unknownSvc}).Correct(f.plan, f.store.Snapshot(), "", nil, t0); err == nil {
		t.Fatal("expected unknown baseline service error")
	}
}

func TestLedgerRevisionsIdempotentAndRecomputable(t *testing.T) {
	f := buildFixture(t)
	fillBaseline(f.store, 20, 25, false)
	fillCohorts(f.store, f.plan, 40, 53, 30, 35)
	c := &Corrector{Graph: f.graph, Reference: f.ref}
	snap1 := f.store.Snapshot()
	report1, err := c.Correct(f.plan, snap1, "", nil, t0)
	if err != nil {
		t.Fatal(err)
	}
	ledger := NewLedger()
	rec1, err := ledger.Append(report1)
	if err != nil || rec1.Revision != 1 {
		t.Fatalf("first append: %+v %v", rec1, err)
	}
	// Same frozen inputs replay to the same revision, never a duplicate entry.
	replay, err := ledger.Append(report1)
	if err != nil || replay.Revision != 1 {
		t.Fatalf("idempotent append failed: %+v %v", replay, err)
	}
	// New baseline evidence arrives: only a new revision is created.
	req(f.store, 905, "b-post-3", "bench", "bench-unit", postS+12, 27, "")
	snap2 := f.store.Snapshot()
	report2, err := c.Correct(f.plan, snap2, "", nil, t0)
	if err != nil {
		t.Fatal(err)
	}
	if report2.Digest == report1.Digest {
		t.Fatal("new evidence must change the correction digest")
	}
	rec2, err := ledger.Append(report2)
	if err != nil || rec2.Revision != 2 {
		t.Fatalf("second revision: %+v %v", rec2, err)
	}
	history := ledger.History(f.plan.ID, f.plan.Revision, f.ref)
	if len(history) != 2 || history[0].Report.Digest != report1.Digest {
		t.Fatalf("history must preserve both revisions: %+v", history)
	}
	// Recompute every revision against its own pinned generation.
	if _, err := Recompute(c, f.plan, snap1, history[0]); err != nil {
		t.Fatalf("revision 1 not reproducible: %v", err)
	}
	if _, err := Recompute(c, f.plan, snap2, history[1]); err != nil {
		t.Fatalf("revision 2 not reproducible: %v", err)
	}
	// Whole-chain verification fetches the generation each revision pins.
	if err := ledger.VerifyReplay(c, f.plan, f.store.SnapshotAt, f.ref); err != nil {
		t.Fatalf("chain verify failed: %v", err)
	}
	// Feeding the wrong generation must fail loudly rather than silently pass.
	if _, err := Recompute(c, f.plan, snap2, history[0]); err == nil {
		t.Fatal("expected generation mismatch error")
	}
	// Different reference citation starts an independent chain.
	otherRef, _ := NewReference("bench-ref", f.graph.Revision(), "bench", "latency_ms", f.ref.PreWindow, model.Window{Start: postS, End: postE + 1}, 2)
	if got := ledger.History(f.plan.ID, f.plan.Revision, otherRef); len(got) != 0 {
		t.Fatal("changed reference must not share a revision chain")
	}
	if len(ledger.Chains()) != 1 {
		t.Fatalf("chains=%v", ledger.Chains())
	}
}

func TestRecomputeDetectsTampering(t *testing.T) {
	f := buildFixture(t)
	fillBaseline(f.store, 20, 25, false)
	fillCohorts(f.store, f.plan, 40, 53, 30, 35)
	c := &Corrector{Graph: f.graph, Reference: f.ref}
	report, err := c.Correct(f.plan, f.store.Snapshot(), "", nil, t0)
	if err != nil {
		t.Fatal(err)
	}
	ledger := NewLedger()
	rec, _ := ledger.Append(report)
	tampered := rec
	tampered.Report.Buckets[0].CommonDrift = 999
	// Re-stamp the digest as an honest serialization would, then prove the
	// independent recomputation still rejects the altered revision.
	tampered.Report.Digest, _ = model.CanonicalDigest(tampered.Report)
	if _, err := Recompute(c, f.plan, f.store.Snapshot(), tampered); err == nil {
		t.Fatal("tampered revision must fail recomputation")
	}
	if err := ledger.VerifyReplay(c, f.plan, f.store.SnapshotAt, f.ref); err != nil {
		t.Fatalf("untouched ledger revision must still verify: %v", err)
	}
}

func TestExclusionReasonsRecomputeAndMatchAttribution(t *testing.T) {
	f := buildFixture(t)
	fillBaseline(f.store, 20, 25, false)
	fillCohorts(f.store, f.plan, 40, 53, 30, 35)
	// A retry duplicate and an event from an unassigned unit must be excluded
	// with stable, recomputable reasons.
	dup := model.Evidence{ID: "dup", Source: "src-entry", Sequence: 500, ObservedAt: postS + 5, EventTime: postS + 5, Kind: model.RequestEvidence, ServiceID: "entry", UnitID: treatmentUnit(t, f.plan), LogicalRequest: treatmentUnit(t, f.plan) + "-retry", Attempt: 1, Metric: "latency_ms", Value: 41, Success: true}
	if _, err := f.store.Append(dup); err != nil {
		t.Fatal(err)
	}
	dup2 := dup
	dup2.ID = "dup-2"
	dup2.Attempt = 2
	dup2.Sequence = 501
	if _, err := f.store.Append(dup2); err != nil {
		t.Fatal(err)
	}
	ghost := model.Evidence{ID: "ghost", Source: "src-entry", Sequence: 502, ObservedAt: postS + 6, EventTime: postS + 6, Kind: model.RequestEvidence, ServiceID: "entry", UnitID: "not-assigned", LogicalRequest: "ghost", Attempt: 1, Metric: "latency_ms", Value: 41, Success: true}
	if _, err := f.store.Append(ghost); err != nil {
		t.Fatal(err)
	}
	c := &Corrector{Graph: f.graph, Reference: f.ref}
	r1, err := c.Correct(f.plan, f.store.Snapshot(), "", nil, t0)
	if err != nil {
		t.Fatal(err)
	}
	if r1.Excluded["dup-2"] != "retry attempt deduplicated" {
		t.Fatalf("retry exclusion=%q", r1.Excluded["dup-2"])
	}
	if r1.Excluded["ghost"] != "unit is not assigned" {
		t.Fatalf("unassigned exclusion=%q", r1.Excluded["ghost"])
	}
	r2, err := c.Correct(f.plan, f.store.Snapshot(), "", nil, t0)
	if err != nil {
		t.Fatal(err)
	}
	if r1.Digest != r2.Digest {
		t.Fatal("exclusion reasons must be deterministic across recomputation")
	}
}

func TestCheckoutScenarioIntegration(t *testing.T) {
	start := int64(1_800_000_000) * scenario.Second
	sc, err := scenario.BuildCheckout(start)
	if err != nil {
		t.Fatal(err)
	}
	store := observe.NewMemory()
	sim := newSimulator(sc, store)
	if _, err := sim.Run(); err != nil {
		t.Fatal(err)
	}
	pre := model.Window{Start: start, End: start + 60*scenario.Second}
	post := model.Window{Start: start + 60*scenario.Second, End: start + 120*scenario.Second}
	// "checkout" carries experiment units but no perturbation targets it;
	ref, err := NewReference("checkout-baseline", sc.Graph.Revision(), "checkout", "latency_ms", pre, post, 2)
	if err != nil {
		t.Fatal(err)
	}
	report, err := (&Corrector{Graph: sc.Graph, Reference: ref}).Correct(sc.Plan, store.Snapshot(), "", nil, start)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Buckets) == 0 {
		t.Fatal("expected correction buckets for checkout strata")
	}
	for _, b := range report.Buckets {
		if b.Status != StatusCorrectable {
			t.Fatalf("bucket %s uncorrectable: %s", b.Stratum, b.Reason)
		}
		if math.IsNaN(b.CommonDrift) || math.IsNaN(b.ResidualDifferenceInDifferences) {
			t.Fatalf("non-finite decomposition in %s", b.Stratum)
		}
	}
}

func treatmentUnit(t *testing.T, plan model.Plan) string {
	t.Helper()
	for _, a := range plan.Assignments {
		if a.Cohort == model.Treatment {
			return a.UnitID
		}
	}
	t.Fatal("no treatment unit")
	return ""
}
