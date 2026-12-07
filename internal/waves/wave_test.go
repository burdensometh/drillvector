package waves_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/scenario"
	"drillvector/internal/scheduler"
	"drillvector/internal/waves"
)

const wvTestSecond = int64(1_000_000_000)

func wvWaveOptions() waves.Options {
	return waves.Options{
		PreDuration:         30 * wvTestSecond,
		PostDuration:        40 * wvTestSecond,
		Confidence:          .95,
		BootstrapIterations: 300,
		Seed:                7,
		DeduplicateRetries:  true,
		MinimumPerCohort:    2,
	}
}

// wvRunWaveDrill builds the four-wave scenario, generates evidence and returns
// the drill plus the populated store and snapshot.
func wvRunWaveDrill(t *testing.T, ticks int) (scenario.WaveDrill, *observe.Store, model.EvidenceSnapshot) {
	t.Helper()
	start := int64(1_800_000_000) * wvTestSecond
	drill, err := scenario.BuildWaveDrill(start)
	if err != nil {
		t.Fatalf("BuildWaveDrill: %v", err)
	}
	store := observe.NewMemory()
	sim := scheduler.WaveSimulator{
		Store: store,
		Config: scheduler.WaveConfig{
			Tick: wvTestSecond, Ticks: ticks, Start: drill.Start, Seed: 20261207,
			Profiles: drill.Profiles, RetryFailures: true, MaxAttempts: 2,
			ControlUnits: drill.ControlUnits,
		},
		Rollouts: drill.Rollouts,
	}
	if _, err := sim.Run(); err != nil {
		t.Fatalf("WaveSimulator.Run: %v", err)
	}
	return drill, store, store.Snapshot()
}

func wvResultByWave(t *testing.T, r *waves.Report, id string) waves.Result {
	t.Helper()
	for _, w := range r.Results {
		if w.WaveID == id {
			return w
		}
	}
	t.Fatalf("wave %s missing from report", id)
	return waves.Result{}
}

func wvWaveByID(r *waves.Report, id string) waves.Wave {
	for _, w := range r.Waves {
		if w.ID == id {
			return w
		}
	}
	return waves.Wave{}
}

func wvAssertSortedEqual(t *testing.T, got, want []string, label string) {
	t.Helper()
	g := append([]string(nil), got...)
	sort.Strings(g)
	w := append([]string(nil), want...)
	sort.Strings(w)
	if strings.Join(g, ",") != strings.Join(w, ",") {
		t.Fatalf("%s: got %v want %v", label, g, w)
	}
}

// TestWaveDrillEndToEnd exercises every headline invariant on the deterministic
// four-wave drill: per-wave before/after effects, dynamic controls, cumulative
// exposure exclusion, abort preservation, evidence anchors, deterministic
// recomputation, late-record generation pinning and the report ledger.
func TestWaveDrillEndToEnd(t *testing.T) {
	drill, store, snap := wvRunWaveDrill(t, scenario.WaveTickCount)
	bookSnap := drill.Book.Snapshot()
	opts := wvWaveOptions()

	report1, err := waves.Analyze(drill.Plan, bookSnap, snap, opts)
	if err != nil {
		t.Fatalf("Analyze: %v", err)
	}
	if !report1.Passed {
		for _, r := range report1.Results {
			if !r.Complete {
				t.Errorf("wave %s incomplete: %s", r.WaveID, r.Reason)
			}
		}
		t.Fatalf("report did not pass")
	}
	if len(report1.Results) != 4 {
		t.Fatalf("expected 4 wave results, got %d", len(report1.Results))
	}
	if report1.EvidenceGeneration != snap.Generation || report1.BookGeneration != bookSnap.Generation {
		t.Fatalf("report does not pin snapshot generations")
	}

	base := drill.Start
	rel := func(ns int64) int64 { return base + ns*wvTestSecond }

	// --- Wave A: first rollout, every other unit is a valid control. ---
	a := wvResultByWave(t, report1, "wave-a")
	if a.Status != waves.StatusCompleted || !a.Complete {
		t.Fatalf("wave-a status=%s complete=%v reason=%q", a.Status, a.Complete, a.Reason)
	}
	if a.ActualStart != rel(60) || a.ActualEnd != rel(120) {
		t.Fatalf("wave-a boundaries %d/%d", a.ActualStart, a.ActualEnd)
	}
	if a.PreWindow != (model.Window{Start: rel(30), End: rel(60)}) ||
		a.PostWindow != (model.Window{Start: rel(60), End: rel(100)}) {
		t.Fatalf("wave-a windows wrong: %+v %+v", a.PreWindow, a.PostWindow)
	}
	wvAssertSortedEqual(t, a.TreatmentUnits, []string{
		"payment-z0-0", "payment-z0-1", "payment-z1-0", "payment-z1-1",
	}, "wave-a treatment")
	if len(a.AlreadyExposedUnits) != 0 {
		t.Fatalf("wave-a should have no prior exposed units, got %v", a.AlreadyExposedUnits)
	}
	if len(a.ControlUnits) != 16 {
		t.Fatalf("wave-a control pool should be 16 units, got %d: %v", len(a.ControlUnits), a.ControlUnits)
	}
	if a.Estimate < 20 {
		t.Fatalf("wave-a expected ~35ms effect, got %.3f", a.Estimate)
	}
	if !(a.Interval.Lower <= a.Estimate && a.Estimate <= a.Interval.Upper) {
		t.Fatalf("wave-a interval not ordered: %+v", a.Interval)
	}

	// --- Wave B: wave A units are already exposed and must be excluded. ---
	b := wvResultByWave(t, report1, "wave-b")
	wvAssertSortedEqual(t, b.TreatmentUnits, []string{
		"payment-z0-2", "payment-z0-3", "payment-z1-2", "payment-z1-3",
	}, "wave-b treatment")
	wvAssertSortedEqual(t, b.AlreadyExposedUnits, []string{
		"payment-z0-0", "payment-z0-1", "payment-z1-0", "payment-z1-1",
	}, "wave-b already exposed")
	for _, u := range b.ControlUnits {
		if strings.HasSuffix(u, "-0") || strings.HasSuffix(u, "-1") {
			// slot 0/1 per zone are wave A units and must never be controls.
			for _, prefix := range []string{"payment-z0-", "payment-z1-"} {
				if strings.HasPrefix(u, prefix) {
					slot := strings.TrimPrefix(u, prefix)
					if slot == "0" || slot == "1" {
						t.Fatalf("already-exposed wave A unit %s entered wave-b controls", u)
					}
				}
			}
		}
	}
	if len(b.ControlUnits) != 12 {
		t.Fatalf("wave-b control pool should be 12, got %d: %v", len(b.ControlUnits), b.ControlUnits)
	}
	if b.Estimate < 20 {
		t.Fatalf("wave-b expected ~35ms effect, got %.3f", b.Estimate)
	}

	// Record-level proof: wave A records inside wave B windows are excluded
	// with the cumulative-exposure reason.
	evByID := map[string]model.Evidence{}
	for _, e := range snap.Events {
		evByID[e.ID] = e
	}
	foundPriorExclusion := false
	for id, reason := range b.Excluded {
		if reason == "unit was already exposed by an earlier wave" {
			if e, ok := evByID[id]; ok {
				if e.UnitID == "payment-z0-0" || e.UnitID == "payment-z1-1" {
					foundPriorExclusion = true
				}
			}
		}
	}
	if !foundPriorExclusion {
		t.Fatalf("wave-b did not exclude prior-wave records at record level")
	}

	// --- Wave C: A+B (8 units) excluded; D + permanent remain controls. ---
	c := wvResultByWave(t, report1, "wave-c")
	wvAssertSortedEqual(t, c.AlreadyExposedUnits, []string{
		"payment-z0-0", "payment-z0-1", "payment-z0-2", "payment-z0-3",
		"payment-z1-0", "payment-z1-1", "payment-z1-2", "payment-z1-3",
	}, "wave-c already exposed")
	if len(c.ControlUnits) != 8 {
		t.Fatalf("wave-c control pool should be 8, got %d: %v", len(c.ControlUnits), c.ControlUnits)
	}
	if c.Estimate < 20 {
		t.Fatalf("wave-c expected ~35ms effect, got %.3f", c.Estimate)
	}

	// --- Wave D: abort preserves the two executed facts; the two units the
	// abort never reached stay in the control pool. ---
	d := wvResultByWave(t, report1, "wave-d")
	if d.Status != waves.StatusAborted {
		t.Fatalf("wave-d status = %s, want aborted", d.Status)
	}
	if d.ActualStart != rel(270) || d.ActualEnd != rel(282) {
		t.Fatalf("wave-d abort boundaries wrong: start=%d end=%d (want %d/%d)",
			d.ActualStart, d.ActualEnd, rel(270), rel(282))
	}
	if d.PostWindow != (model.Window{Start: rel(270), End: rel(282)}) {
		t.Fatalf("wave-d post window must be clipped at abort: %+v", d.PostWindow)
	}
	wvAssertSortedEqual(t, d.TreatmentUnits, []string{"payment-z0-6", "payment-z1-6"}, "wave-d executed treatment")
	wvAssertSortedEqual(t, d.NotExecutedUnits, []string{"payment-z0-7", "payment-z1-7"}, "wave-d not executed")
	wvAssertSortedEqual(t, d.ControlUnits, []string{
		"payment-z0-7", "payment-z0-8", "payment-z0-9",
		"payment-z1-7", "payment-z1-8", "payment-z1-9",
	}, "wave-d controls include abort-missed and permanent units")
	if len(d.AlreadyExposedUnits) != 12 {
		t.Fatalf("wave-d should exclude 12 prior units, got %d", len(d.AlreadyExposedUnits))
	}
	if !d.Complete || d.Estimate < 20 {
		t.Fatalf("aborted wave must still produce a complete positive effect: complete=%v est=%.3f reason=%q",
			d.Complete, d.Estimate, d.Reason)
	}
	rd := wvWaveByID(report1, "wave-d")
	if rd.Status != waves.StatusAborted || rd.AbortReason == "" {
		t.Fatalf("resolved wave-d lost abort fact: status=%s reason=%q", rd.Status, rd.AbortReason)
	}
	wvAssertSortedEqual(t, rd.ExecutedUnits, []string{"payment-z0-6", "payment-z1-6"}, "resolved wave-d executed")

	// --- Every boundary is explainable by immutable fact/evidence ids. ---
	factIDs := map[string]bool{}
	for _, f := range bookSnap.Facts {
		factIDs[f.ID] = true
	}
	evidenceIDs := map[string]bool{}
	for _, e := range snap.Events {
		evidenceIDs[e.ID] = true
	}
	for _, r := range report1.Results {
		if len(r.StartAnchors) == 0 || len(r.EndAnchors) == 0 {
			t.Fatalf("wave %s has empty boundary anchors", r.WaveID)
		}
		for _, an := range append(append([]waves.Anchor{}, r.StartAnchors...), r.EndAnchors...) {
			if !(factIDs[an.ID] || evidenceIDs[an.ID]) {
				t.Fatalf("wave %s anchor %s/%s does not resolve to a fact or evidence id", r.WaveID, an.Kind, an.ID)
			}
		}
	}
	if !factIDs["fact-wave-d-aborted"] {
		t.Fatalf("abort fact missing from book snapshot")
	}
	// The abort anchor must point at the immutable abort fact at t=282s.
	var abortAnchor *waves.Anchor
	for i := range d.EndAnchors {
		if d.EndAnchors[i].ID == "fact-wave-d-aborted" {
			abortAnchor = &d.EndAnchors[i]
		}
	}
	if abortAnchor == nil || abortAnchor.At != rel(282) {
		t.Fatalf("abort anchor missing or wrong time: %+v", abortAnchor)
	}

	// --- Deterministic recomputation over identical pinned inputs. ---
	reportAgain, err := waves.Analyze(drill.Plan, bookSnap, snap, opts)
	if err != nil {
		t.Fatalf("recompute: %v", err)
	}
	if reportAgain.Digest != report1.Digest {
		t.Fatalf("recompute digest mismatch:\nfirst=%s\nagain=%s", report1.Digest, reportAgain.Digest)
	}

	// --- Late-arriving records advance only the evidence generation and
	// produce a new report; the pinned first tuple still replays exactly. ---
	for i := 0; i < 12; i++ {
		unit := []string{"payment-z0-4", "payment-z1-5"}[i%2]
		lateID := fmt.Sprintf("test-late-%04d", i)
		e := model.Evidence{
			ID: lateID, Source: "late-arrival-test", Sequence: uint64(i + 1),
			ObservedAt: base + 400*wvTestSecond + int64(i),
			EventTime:  base + (205+int64(i%30))*wvTestSecond,
			Kind:       model.RequestEvidence, ServiceID: "payment", UnitID: unit,
			LogicalRequest: lateID, Attempt: 1, Metric: "latency_ms",
			Value: 63 + float64(i), Success: true, PerturbationID: "wave-c-payment-delay",
			Attributes: map[string]string{"late_arrival": "true"},
		}
		if _, err := store.Append(e); err != nil {
			t.Fatalf("append late record: %v", err)
		}
	}
	snap2 := store.Snapshot()
	report2, err := waves.Analyze(drill.Plan, drill.Book.Snapshot(), snap2, opts)
	if err != nil {
		t.Fatalf("second Analyze: %v", err)
	}
	if report2.EvidenceGeneration <= report1.EvidenceGeneration {
		t.Fatalf("late records did not advance generation: %d -> %d",
			report1.EvidenceGeneration, report2.EvidenceGeneration)
	}
	if report2.Digest == report1.Digest {
		t.Fatalf("late records must produce a new result digest")
	}
	c2 := wvResultByWave(t, report2, "wave-c")
	if c2.Counts.TreatmentPost != c.Counts.TreatmentPost+12 {
		t.Fatalf("late records should only enter the new wave-c result: before=%d after=%d",
			c.Counts.TreatmentPost, c2.Counts.TreatmentPost)
	}
	// The first report object is untouched and replays from its pinned gen.
	pinnedEv, err := store.SnapshotAt(report1.EvidenceGeneration)
	if err != nil {
		t.Fatal(err)
	}
	pinnedBook, err := drill.Book.SnapshotAt(report1.BookGeneration)
	if err != nil {
		t.Fatal(err)
	}
	replay1, err := waves.Analyze(drill.Plan, pinnedBook, pinnedEv, opts)
	if err != nil {
		t.Fatalf("pinned replay: %v", err)
	}
	if replay1.Digest != report1.Digest {
		t.Fatalf("pinned first result no longer reproduces: %s != %s", replay1.Digest, report1.Digest)
	}

	// --- Ledger keeps both results; identical recompute is idempotent. ---
	ledger := waves.NewLedger()
	rec1, changed1, err := ledger.Recompute("drill", report1, 1)
	if err != nil || !changed1 {
		t.Fatalf("first ledger store: changed=%v err=%v", changed1, err)
	}
	if rec1.Report.Digest != report1.Digest {
		t.Fatalf("ledger first record does not bind the first report")
	}
	rec2, changed2, err := ledger.Recompute("drill", report2, 2)
	if err != nil || !changed2 {
		t.Fatalf("second ledger store: changed=%v err=%v", changed2, err)
	}
	if rec2.Report.Digest != report2.Digest {
		t.Fatalf("ledger second record does not bind the new report")
	}
	rec2Again, changedAgain, err := ledger.Recompute("drill", report2, 3)
	if err != nil || changedAgain || rec2Again.Report.Digest != rec2.Report.Digest {
		t.Fatalf("identical latest recompute must be a no-op: changed=%v err=%v", changedAgain, err)
	}
	hist := ledger.History("drill")
	if len(hist) != 2 {
		t.Fatalf("ledger should retain exactly two results, got %d", len(hist))
	}
	if hist[0].Report.Digest != report1.Digest || hist[1].Report.Digest != report2.Digest {
		t.Fatalf("ledger history order/pinning wrong")
	}
	latest, ok := ledger.Latest("drill")
	if !ok || latest.Report.Digest != report2.Digest {
		t.Fatalf("ledger latest must be the late-record result")
	}
}

// TestHandBuiltCohortRules verifies the exact DiD math and the cumulative
// exclusion rule with minimal deterministic records, including a prior-wave
// unit carrying extreme values inside a later wave's windows.
func TestHandBuiltCohortRules(t *testing.T) {
	plan := model.Plan{
		ID: "hand-waves", Revision: 1, TopologyRevision: "topo-hand", Metric: "latency_ms",
		Assignments: []model.Assignment{
			{UnitID: "u1", Stratum: "svc/z0/std", Cohort: model.Treatment},
			{UnitID: "u2", Stratum: "svc/z0/std", Cohort: model.Treatment},
			{UnitID: "u3", Stratum: "svc/z0/std", Cohort: model.Control},
			{UnitID: "u4", Stratum: "svc/z0/std", Cohort: model.Control},
			{UnitID: "u5", Stratum: "svc/z0/std", Cohort: model.Control},
			{UnitID: "u6", Stratum: "svc/z0/std", Cohort: model.Control},
		},
	}
	specs := []waves.Spec{
		{ID: "w1", Index: 1, ServiceID: "svc", PerturbationID: "p1", Kind: model.Latency, Magnitude: 30,
			Units: []string{"u1", "u2"}, PlannedStart: 1000, PlannedEnd: 1200, ActualStart: 1000, ActualEnd: 1200},
		{ID: "w2", Index: 2, ServiceID: "svc", PerturbationID: "p2", Kind: model.Latency, Magnitude: 30,
			Units: []string{"u3", "u4"}, PlannedStart: 2000, PlannedEnd: 2200, ActualStart: 2000, ActualEnd: 2200},
	}
	book, err := waves.NewBookFromSpecs(specs, "test-controller")
	if err != nil {
		t.Fatal(err)
	}
	store := observe.NewMemory()
	seq := uint64(0)
	appendEv := func(id, unit, pid string, at, val int64) {
		seq++
		e := model.Evidence{
			ID: id, Source: "hand-evidence", Sequence: seq, ObservedAt: at, EventTime: at,
			Kind: model.RequestEvidence, ServiceID: "svc", UnitID: unit, LogicalRequest: id,
			Attempt: 1, Metric: "latency_ms", Value: float64(val), Success: true, PerturbationID: pid,
		}
		if _, err := store.Append(e); err != nil {
			t.Fatalf("append %s: %v", id, err)
		}
	}
	// Wave 1 windows: pre [950,1000), post [1000,1050).
	for _, u := range []string{"u1", "u2", "u3", "u4", "u5", "u6"} {
		appendEv("w1-pre-"+u, u, "", 975, 10)
	}
	appendEv("w1-post-u1", "u1", "p1", 1025, 40)
	appendEv("w1-post-u2", "u2", "p1", 1025, 40)
	for _, u := range []string{"u3", "u4", "u5", "u6"} {
		appendEv("w1-post-"+u, u, "", 1025, 10)
	}
	// Tail activation near w1's end gives the end anchor a nearby record.
	appendEv("w1-tail-u1", "u1", "p1", 1190, 40)
	appendEv("w1-tail-u2", "u2", "p1", 1190, 40)
	// Wave 2 windows: pre [1950,2000), post [2000,2050).
	for _, u := range []string{"u3", "u4", "u5", "u6"} {
		appendEv("w2-pre-"+u, u, "", 1975, 10)
	}
	appendEv("w2-post-u3", "u3", "p2", 2025, 40)
	appendEv("w2-post-u4", "u4", "p2", 2025, 40)
	for _, u := range []string{"u5", "u6"} {
		appendEv("w2-post-"+u, u, "", 2025, 10)
	}
	appendEv("w2-tail-u3", "u3", "p2", 2190, 40)
	appendEv("w2-tail-u4", "u4", "p2", 2190, 40)
	// Prior-exposed units u1/u2 carry extreme values inside w2 windows; they
	// must be excluded from w2's unperturbed sample regardless of value.
	appendEv("bad-u1-w2pre", "u1", "", 1975, 999)
	appendEv("bad-u2-w2post", "u2", "p1", 2025, 999)

	opts := waves.Options{
		PreDuration: 50, PostDuration: 50, Confidence: .95,
		BootstrapIterations: 200, Seed: 1, MinimumPerCohort: 2,
	}
	report, err := waves.Analyze(plan, book.Snapshot(), store.Snapshot(), opts)
	if err != nil {
		t.Fatalf("Analyze: %v", err)
	}
	if !report.Passed {
		t.Fatalf("report not passed: %+v", report.Results)
	}
	r1 := wvResultByWave(t, report, "w1")
	if wvMathAbs(r1.Estimate-30) > 1e-9 {
		t.Fatalf("w1 DiD estimate = %.6f want 30", r1.Estimate)
	}
	wvAssertSortedEqual(t, r1.TreatmentUnits, []string{"u1", "u2"}, "w1 treatment")
	wvAssertSortedEqual(t, r1.ControlUnits, []string{"u3", "u4", "u5", "u6"}, "w1 controls")
	if len(r1.AlreadyExposedUnits) != 0 {
		t.Fatalf("w1 already-exposed should be empty: %v", r1.AlreadyExposedUnits)
	}
	r2 := wvResultByWave(t, report, "w2")
	if wvMathAbs(r2.Estimate-30) > 1e-9 {
		t.Fatalf("w2 DiD estimate = %.6f want 30 (prior-exposed contamination leaked?)", r2.Estimate)
	}
	wvAssertSortedEqual(t, r2.TreatmentUnits, []string{"u3", "u4"}, "w2 treatment")
	wvAssertSortedEqual(t, r2.ControlUnits, []string{"u5", "u6"}, "w2 controls must be only never-exposed units")
	wvAssertSortedEqual(t, r2.AlreadyExposedUnits, []string{"u1", "u2"}, "w2 already-exposed")
	if _, ok := r2.Excluded["bad-u1-w2pre"]; !ok {
		t.Fatalf("prior-exposed record bad-u1-w2pre was not excluded: %+v", r2.Excluded)
	}
	if _, ok := r2.Excluded["bad-u2-w2post"]; !ok {
		t.Fatalf("prior-exposed record bad-u2-w2post was not excluded: %+v", r2.Excluded)
	}
	if r2.Excluded["bad-u1-w2pre"] != "unit was already exposed by an earlier wave" {
		t.Fatalf("unexpected exclusion reason: %q", r2.Excluded["bad-u1-w2pre"])
	}
}

// TestBookImmutabilityAndPersistence covers append identity, duplicate
// receipts, conflict rejection, generation pinning, verify and journal
// round-trip/checksum tamper detection.
func TestBookImmutabilityAndPersistence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "waves.v2.jsonl")
	b, err := waves.OpenBook(path)
	if err != nil {
		t.Fatal(err)
	}
	mkFact := func(seq uint64, id string) waves.Fact {
		return waves.Fact{
			ID: id, Source: "op", Sequence: seq, Type: waves.FactDeclared, WaveID: "w1",
			Index: 1, ServiceID: "svc", EventTime: 1000 + int64(seq), Units: []string{"u1", "u2"},
		}
	}
	rec1, err := b.Append(mkFact(1, "fact-1"))
	if err != nil {
		t.Fatal(err)
	}
	if rec1.Generation != 1 || rec1.Duplicate {
		t.Fatalf("first receipt wrong: %+v", rec1)
	}
	dup, err := b.Append(mkFact(1, "fact-1"))
	if err != nil {
		t.Fatalf("duplicate identical append must succeed: %v", err)
	}
	if !dup.Duplicate || dup.Generation != rec1.Generation || dup.Digest != rec1.Digest {
		t.Fatalf("duplicate receipt wrong: %+v vs %+v", dup, rec1)
	}
	conflict := mkFact(1, "fact-other")
	conflict.Units = []string{"u9"}
	if _, err := b.Append(conflict); err == nil {
		t.Fatalf("conflicting content at same source position must be rejected")
	}
	if err := b.Verify(); err != nil {
		t.Fatalf("Verify: %v", err)
	}
	snap := b.Snapshot()
	if snap.Generation != 1 || snap.Count != 1 {
		t.Fatalf("snapshot wrong: gen=%d count=%d", snap.Generation, snap.Count)
	}
	if _, err := b.SnapshotAt(2); err == nil {
		t.Fatalf("SnapshotAt beyond generation must error")
	}
	pinned, err := b.SnapshotAt(1)
	if err != nil || pinned.Digest != snap.Digest {
		t.Fatalf("SnapshotAt(1) mismatch: %v", err)
	}
	// Reopen the persisted journal.
	reopened, err := waves.OpenBook(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if err := reopened.Verify(); err != nil {
		t.Fatalf("reopened Verify: %v", err)
	}
	rs := reopened.Snapshot()
	if rs.Count != 1 || rs.Digest != snap.Digest {
		t.Fatalf("reopened snapshot mismatch count=%d digest=%s vs %s", rs.Count, rs.Digest, snap.Digest)
	}
	// A journal line with a bad checksum must be rejected on open.
	bad := filepath.Join(dir, "bad.jsonl")
	if err := os.WriteFile(bad, []byte(`{"version":1,"fact":{"id":"x","source":"s","sequence":1,"type":"wave_declared","wave_id":"w","service_id":"svc","event_time":100,"units":["u"]},"checksum":"0000000000000000000000000000000000000000000000000000000000000000"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := waves.OpenBook(bad); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("tampered journal must fail checksum verification, got %v", err)
	}
}

// TestSpecBookDeterminism ensures materializing the same specs twice yields
// identical pinned digests.
func TestSpecBookDeterminism(t *testing.T) {
	specs := []waves.Spec{
		{ID: "w2", Index: 2, ServiceID: "svc", PerturbationID: "p2", Kind: model.ErrorRate, Magnitude: .1,
			Units: []string{"b1", "b2"}, ActualStart: 200, ActualEnd: 300},
		{ID: "w1", Index: 1, ServiceID: "svc", PerturbationID: "p1", Kind: model.Latency, Magnitude: 10,
			Units: []string{"a1", "a2"}, PlannedStart: 100, PlannedEnd: 150, ActualStart: 100, ActualEnd: 150},
	}
	b1, err := waves.NewBookFromSpecs(specs, "src")
	if err != nil {
		t.Fatal(err)
	}
	b2, err := waves.NewBookFromSpecs(specs, "src")
	if err != nil {
		t.Fatal(err)
	}
	if b1.Snapshot().Digest != b2.Snapshot().Digest {
		t.Fatalf("spec books differ:\n%s\n%s", b1.Snapshot().Digest, b2.Snapshot().Digest)
	}
	// JSON serialization of a report must be well-formed and carry the anchors.
	plan := model.Plan{ID: "p", Metric: "latency_ms", Assignments: []model.Assignment{
		{UnitID: "a1", Stratum: "s", Cohort: model.Treatment},
		{UnitID: "a2", Stratum: "s", Cohort: model.Treatment},
		{UnitID: "b1", Stratum: "s", Cohort: model.Control},
		{UnitID: "b2", Stratum: "s", Cohort: model.Control},
	}}
	store := observe.NewMemory()
	seq := uint64(0)
	for _, u := range []string{"a1", "a2", "b1", "b2"} {
		for _, at := range []int64{90, 110} {
			seq++
			pid := ""
			val := 10.0
			if at == 110 && (u == "a1" || u == "a2") {
				pid, val = "p1", 25
			}
			e := model.Evidence{ID: "e-" + u + "-" + wvItoa(at), Source: "s", Sequence: seq,
				ObservedAt: at, EventTime: at, Kind: model.RequestEvidence, ServiceID: "svc",
				UnitID: u, LogicalRequest: "l-" + u + "-" + wvItoa(at), Attempt: 1,
				Metric: "latency_ms", Value: val, Success: true, PerturbationID: pid}
			if _, err := store.Append(e); err != nil {
				t.Fatal(err)
			}
		}
	}
	rep, err := waves.Analyze(plan, b1.Snapshot(), store.Snapshot(), waves.Options{
		PreDuration: 50, PostDuration: 50, BootstrapIterations: 200, Seed: 3, MinimumPerCohort: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(rep)
	if err != nil {
		t.Fatal(err)
	}
	var back waves.Report
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatalf("report JSON round-trip: %v", err)
	}
	if back.Digest != rep.Digest {
		t.Fatalf("report digest lost in JSON round-trip")
	}
}

func wvMathAbs(x float64) float64 {
	if x < 0 {
		return -x
	}
	return x
}

func wvItoa(n int64) string { return strconv.FormatInt(n, 10) }
