// Package dv05verify is the self-contained verification suite for the
// drillvector-05 attribution-identity / receipt-reuse / revision-comparison
// contract. It exercises only exported surfaces (plus in-module packages) and
// is kept in a uniquely named directory so it cannot collide with the
// task's own acceptance material.
package dv05verify

import (
	"bytes"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	drillvector "drillvector"
	"drillvector/internal/api"
	"drillvector/internal/archive"
	"drillvector/internal/attribution"
	"drillvector/internal/evaluation"
	"drillvector/internal/experiment"
	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/planner"
	"drillvector/internal/replay"
	"drillvector/internal/report"
	"drillvector/internal/revision"
	"drillvector/internal/scenario"
	"drillvector/internal/scheduler"
	"drillvector/internal/stats"
	"drillvector/internal/topology"
)

const sec int64 = 1_000_000_000

type checkout struct {
	graph *topology.Graph
	plan  model.Plan
	store *observe.Store
	snap  model.EvidenceSnapshot
	pre   model.Window
	post  model.Window
	start int64
}

func newCheckout(t *testing.T) checkout {
	t.Helper()
	start := int64(1_800_000_000) * scenario.Second
	sc, err := scenario.BuildCheckout(start)
	if err != nil {
		t.Fatal(err)
	}
	store := observe.NewMemory()
	sim := scheduler.Simulator{Graph: sc.Graph, Plan: sc.Plan, Store: store, Config: scheduler.Config{
		Tick: scenario.Second, Ticks: 120, Seed: 99,
		Profiles: sc.Profiles, RetryFailures: true, MaxAttempts: 2,
	}}
	if _, err := sim.Run(); err != nil {
		t.Fatal(err)
	}
	return checkout{
		graph: sc.Graph, plan: sc.Plan, store: store, snap: store.Snapshot(), start: start,
		pre:  model.Window{Start: start, End: start + 60*scenario.Second},
		post: model.Window{Start: start + 60*scenario.Second, End: start + 120*scenario.Second},
	}
}

func (c checkout) legacyOpts(seed int64, iterations int) attribution.Options {
	return attribution.Options{
		PreWindow: c.pre, PostWindow: c.post, Confidence: .95,
		BootstrapIterations: iterations, Seed: seed,
		ExcludeOverlap: true, DeduplicateRetries: true, MinimumPerCohort: 2,
	}
}

func (c checkout) engine() *attribution.Engine { return &attribution.Engine{Graph: c.graph} }

// --- Backward compatibility: frozen golden numbers -----------------------

func TestDV05LegacyGoldenParity(t *testing.T) {
	c := newCheckout(t)
	cases := []struct {
		seed, iter int64
		lo, hi     float64
	}{
		{4, 500, -0.09130088387900770, 35.15408413960860656},
		{44, 1000, -0.09130088387900770, 35.12374349219843594},
	}
	for _, tc := range cases {
		r, err := c.engine().Analyze(c.plan, c.snap, c.legacyOpts(tc.seed, int(tc.iter)))
		if err != nil {
			t.Fatal(err)
		}
		if r.Interval.Estimate != 17.51622130415971412 || r.Interval.Lower != tc.lo || r.Interval.Upper != tc.hi {
			t.Fatalf("golden drift seed=%d: est=%.17f lo=%.17f hi=%.17f", tc.seed, r.Interval.Estimate, r.Interval.Lower, r.Interval.Upper)
		}
		if r.Method != model.EstimatorLegacyDiDBootstrap || r.MethodVersion != model.VersionV1 {
			t.Fatalf("legacy label drifted: %q@%q", r.Method, r.MethodVersion)
		}
	}
}

// --- Identity: every input axis participates; unknown methods fail closed --

func TestDV05IdentityAxesAndUnknownMethods(t *testing.T) {
	c := newCheckout(t)
	base := c.legacyOpts(44, 1000)
	id0, d0, err := attribution.IdentityOf(c.plan, c.snap, base)
	if err != nil {
		t.Fatal(err)
	}
	if id0.SchemaVersion != model.IdentitySchemaVersion || d0 == "" {
		t.Fatalf("identity incomplete: %+v", id0)
	}
	zero := base
	zero.Confidence, zero.BootstrapIterations, zero.MinimumPerCohort = 0, 0, 0
	if _, dNorm, err := attribution.IdentityOf(c.plan, c.snap, zero); err != nil || dNorm != d0 {
		t.Fatalf("defaults must normalize to the same identity (err=%v)", err)
	}
	mutators := map[string]func(*attribution.Options){
		"estimator":         func(o *attribution.Options) { o.Estimator = model.EstimatorClusterNormal },
		"estimator-version": func(o *attribution.Options) { o.Estimator = model.EstimatorClusterBootstrap; o.EstimatorVersion = "2" },
		"confidence":        func(o *attribution.Options) { o.Confidence = .9 },
		"iterations":        func(o *attribution.Options) { o.BootstrapIterations = 2000 },
		"seed":              func(o *attribution.Options) { o.Seed = 7 },
		"exclude-overlap":   func(o *attribution.Options) { o.ExcludeOverlap = false },
		"dedup":             func(o *attribution.Options) { o.DeduplicateRetries = false },
		"min-cohort":        func(o *attribution.Options) { o.MinimumPerCohort = 3 },
		"strategy":          func(o *attribution.Options) { o.Strategy = model.StrategyTopologyExposure },
		"strategy-version":  func(o *attribution.Options) { o.Strategy = model.StrategyLegacyOverlap; o.StrategyVersion = "2" },
		"threshold": func(o *attribution.Options) {
			o.Strategy = model.StrategyTopologyExposure
			o.MinExposureProbability = .5
		},
		"reject-overlap":   func(o *attribution.Options) { o.Strategy = model.StrategyOverlapPolicy; o.RejectAnyOverlap = true },
		"allow-same":       func(o *attribution.Options) { o.Strategy = model.StrategyOverlapPolicy; o.AllowSamePerturbation = true },
		"require-evidence": func(o *attribution.Options) { o.Strategy = model.StrategyOverlapPolicy; o.RequireEvidence = true },
		"window":           func(o *attribution.Options) { o.PostWindow.End = o.PostWindow.Start + 59*scenario.Second },
	}
	for name, mutate := range mutators {
		o := base
		mutate(&o)
		_, d, err := attribution.IdentityOf(c.plan, c.snap, o)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if d == d0 {
			t.Errorf("changing %s must change the identity digest", name)
		}
	}
	scope0, _ := id0.ScopeDigest()
	for _, o := range []attribution.Options{
		func() attribution.Options {
			o := base
			o.Estimator = model.EstimatorClusterBootstrap
			o.Strategy = model.StrategyLegacyOverlap
			return o
		}(),
		func() attribution.Options {
			o := base
			o.Estimator = model.EstimatorClusterNormal
			o.Strategy = model.StrategyLegacyOverlap
			return o
		}(),
	} {
		id, _, _ := attribution.IdentityOf(c.plan, c.snap, o)
		if scope, _ := id.ScopeDigest(); scope != scope0 {
			t.Fatal("method variants must share the plan/topology/generation scope")
		}
	}

	for _, bad := range []attribution.Options{
		func() attribution.Options { o := c.legacyOpts(44, 500); o.Estimator = "magic"; return o }(),
		func() attribution.Options { o := c.legacyOpts(44, 500); o.Estimator = "cluster-bootstrap@9"; return o }(),
		func() attribution.Options { o := c.legacyOpts(44, 500); o.Strategy = "magic-policy"; return o }(),
	} {
		if _, err := c.engine().Analyze(c.plan, c.snap, bad); err == nil {
			t.Fatalf("unknown method/strategy must fail closed: %+v", bad)
		}
	}
	empty := &attribution.Engine{Graph: c.graph, Estimators: attribution.NewEstimatorRegistry(), Strategies: attribution.NewStrategyRegistry()}
	if _, err := empty.Analyze(c.plan, c.snap, c.legacyOpts(44, 500)); err == nil {
		t.Fatal("empty custom registry must not fall back to defaults")
	}
}

// --- Method and strategy behavior -----------------------------------------

func TestDV05MethodsAndStrategies(t *testing.T) {
	c := newCheckout(t)

	// Normal CI is deterministic and matches the balanced reference point.
	normalOpts := c.legacyOpts(1, 100)
	normalOpts.Estimator = model.EstimatorClusterNormal
	normalOpts.EstimatorVersion = model.VersionV1
	normalOpts.Strategy = model.StrategyLegacyOverlap
	n1, err := c.engine().Analyze(c.plan, c.snap, normalOpts)
	if err != nil {
		t.Fatal(err)
	}
	n2, _ := c.engine().Analyze(c.plan, c.snap, normalOpts)
	if n1.Digest != n2.Digest {
		t.Fatal("normal estimator must be deterministic")
	}
	ref, err := attribution.IndependentReference(c.plan, c.snap, c.pre, c.post)
	if err != nil {
		t.Fatal(err)
	}
	if n1.Interval.Estimate != ref || !(n1.Interval.Lower <= n1.Interval.Estimate && n1.Interval.Estimate <= n1.Interval.Upper) {
		t.Fatalf("normal estimate %.17f vs ref %.17f, interval %+v", n1.Interval.Estimate, ref, n1.Interval)
	}

	// Topology exposure at default threshold excludes direct-hit payment units.
	expOpts := c.legacyOpts(44, 1000)
	expOpts.Estimator = model.EstimatorClusterBootstrap
	expOpts.EstimatorVersion = model.VersionV1
	expOpts.Strategy = model.StrategyTopologyExposure
	expOpts.StrategyVersion = model.VersionV1
	e, err := c.engine().Analyze(c.plan, c.snap, expOpts)
	if err != nil {
		t.Fatal(err)
	}
	if e.Identity.Exclusions.MinExposureProbability != 1 || len(e.Buckets) != 2 {
		t.Fatalf("exposure strategy should keep exactly the two checkout strata (threshold=%v buckets=%d)", e.Identity.Exclusions.MinExposureProbability, len(e.Buckets))
	}
	for _, b := range e.Buckets {
		if !strings.HasPrefix(b.Stratum, "checkout/") {
			t.Fatalf("unexpected stratum %s", b.Stratum)
		}
	}
	if math.Abs(e.Interval.Estimate) > 1 {
		t.Fatalf("checkout-only effect should be ~0, got %f", e.Interval.Estimate)
	}

	// Rule-only strategy change keeps the sample fingerprint but changes identity.
	policyOpts := c.legacyOpts(44, 1000)
	policyOpts.Estimator = model.EstimatorLegacyDiDBootstrap
	policyOpts.EstimatorVersion = model.VersionV1
	policyOpts.Strategy = model.StrategyOverlapPolicy
	policyOpts.StrategyVersion = model.VersionV1
	p, err := c.engine().Analyze(c.plan, c.snap, policyOpts)
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := c.engine().Analyze(c.plan, c.snap, c.legacyOpts(44, 1000))
	if err != nil {
		t.Fatal(err)
	}
	if legacy.Sample.Fingerprint != p.Sample.Fingerprint || legacy.IdentityDigest == p.IdentityDigest || legacy.Digest == p.Digest {
		t.Fatal("rule-only change must keep sample but bind a new identity/digest")
	}

	// Custom registered estimator is dispatched.
	reg := attribution.NewEstimatorRegistry()
	if err := reg.Register(attribution.Estimator{Name: "constant-ci", Version: "1", Run: func(_ []stats.Cluster, _ float64, _ int, _ int64) (model.Interval, error) {
		return model.Interval{Estimate: 42, Lower: 41, Upper: 43, Level: .95}, nil
	}}); err != nil {
		t.Fatal(err)
	}
	custom := c.legacyOpts(1, 100)
	custom.Estimator = "constant-ci"
	cr, err := (&attribution.Engine{Graph: c.graph, Estimators: reg}).Analyze(c.plan, c.snap, custom)
	if err != nil {
		t.Fatal(err)
	}
	if cr.Interval.Estimate != 42 {
		t.Fatalf("custom estimator not dispatched: %+v", cr.Interval)
	}
}

// --- Ledger receipt reuse and revision series ----------------------------

func TestDV05LedgerReuseAndRevisions(t *testing.T) {
	c := newCheckout(t)
	ledger := replay.NewLedger()
	opts := c.legacyOpts(4, 500)

	r1, err := ledger.Recompute(c.engine(), c.plan, c.snap, opts, 1000)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := ledger.Recompute(c.engine(), c.plan, c.snap, opts, 2000)
	if err != nil {
		t.Fatal(err)
	}
	if !r2.Reused || r1.Reused || r1.Receipt.ID != r2.Receipt.ID {
		t.Fatal("identical inputs must reuse the exact receipt")
	}
	seed := opts
	seed.Seed = 5
	r3, err := ledger.Recompute(c.engine(), c.plan, c.snap, seed, 3000)
	if err != nil {
		t.Fatal(err)
	}
	if r3.Reused || r3.Receipt.Revision != 2 || r3.Receipt.PreviousDigest != r1.Result.Digest {
		t.Fatalf("seed change must chain revision 2 (reused=%v rev=%d)", r3.Reused, r3.Receipt.Revision)
	}
	exp := opts
	exp.Strategy = model.StrategyTopologyExposure
	exp.StrategyVersion = model.VersionV1
	r4, err := ledger.Recompute(c.engine(), c.plan, c.snap, exp, 4000)
	if err != nil {
		t.Fatal(err)
	}
	if r4.Receipt.Revision != 3 || r4.Receipt.ScopeDigest != r1.Receipt.ScopeDigest {
		t.Fatal("strategy variant is revision 3 in the same scope")
	}
	if h := ledger.History(c.plan.ID, c.plan.Revision); len(h) != 3 {
		t.Fatalf("history len=%d want 3 (reuse must not append)", len(h))
	}
	early, err := c.store.SnapshotAt(c.snap.Generation - 100)
	if err != nil {
		t.Fatal(err)
	}
	r5, err := ledger.Recompute(c.engine(), c.plan, early, opts, 5000)
	if err != nil {
		t.Fatal(err)
	}
	if r5.Receipt.ScopeDigest == r1.Receipt.ScopeDigest || r5.Receipt.Revision != 1 {
		t.Fatal("evidence generation change opens a new scope with revision 1")
	}

	// Deterministic content digest across independent ledgers/engines.
	l2 := replay.NewLedger()
	a1, _ := l2.Recompute(c.engine(), c.plan, c.snap, opts, 1)
	l3 := replay.NewLedger()
	a2, _ := l3.Recompute(&attribution.Engine{Graph: c.graph}, c.plan, c.snap, opts, 9)
	if a1.Result.Digest != a2.Result.Digest || a1.Receipt.ID != a2.Receipt.ID {
		t.Fatal("identical inputs must reproduce content digest and receipt id")
	}
}

// --- Revision classification ---------------------------------------------

func TestDV05RevisionClassification(t *testing.T) {
	c := newCheckout(t)
	a := c.mustAnalyze(t, c.legacyOpts(4, 500))

	normalOpts := c.legacyOpts(4, 500)
	normalOpts.Estimator = model.EstimatorClusterNormal
	normalOpts.EstimatorVersion = model.VersionV1
	normalOpts.Strategy = model.StrategyLegacyOverlap
	normalOpts.StrategyVersion = model.VersionV1
	b := c.mustAnalyze(t, normalOpts)
	cmp, err := revision.Compare(a, b)
	if err != nil {
		t.Fatal(err)
	}
	if cmp.Classification != revision.ClassEstimator || cmp.SampleSetChanged || !cmp.EstimatorChanged {
		t.Fatalf("estimator-only misclassified: %q flags=%+v", cmp.Classification, cmp)
	}

	expOpts := c.legacyOpts(4, 500)
	expOpts.Estimator = model.EstimatorLegacyDiDBootstrap
	expOpts.EstimatorVersion = model.VersionV1
	expOpts.Strategy = model.StrategyTopologyExposure
	expOpts.StrategyVersion = model.VersionV1
	d := c.mustAnalyze(t, expOpts)
	cmp2, err := revision.Compare(a, d)
	if err != nil {
		t.Fatal(err)
	}
	if cmp2.Classification != revision.ClassSampleSet || !cmp2.SampleSetChanged || cmp2.EstimatorChanged {
		t.Fatalf("sample-only misclassified: %q", cmp2.Classification)
	}
	if len(cmp2.SampleSet.RemovedEvidenceIDs) != 2880 || len(cmp2.SampleSet.NewExclusions) != 2880 {
		t.Fatalf("row accounting wrong: removed=%d newExcl=%d", len(cmp2.SampleSet.RemovedEvidenceIDs), len(cmp2.SampleSet.NewExclusions))
	}
	joined := strings.Join(cmp2.SampleSet.ChangedStrata, ",")
	if !strings.Contains(joined, "payment/z0/standard") || !strings.Contains(joined, "payment/z1/standard") {
		t.Fatalf("disappeared payment strata missing: %v", cmp2.SampleSet.ChangedStrata)
	}

	mixedOpts := c.legacyOpts(4, 500)
	mixedOpts.Estimator = model.EstimatorClusterBootstrap
	mixedOpts.EstimatorVersion = model.VersionV1
	mixedOpts.Strategy = model.StrategyTopologyExposure
	mixedOpts.StrategyVersion = model.VersionV1
	e := c.mustAnalyze(t, mixedOpts)
	cmp3, _ := revision.Compare(a, e)
	if cmp3.Classification != revision.ClassMixed {
		t.Fatalf("mixed misclassified: %q", cmp3.Classification)
	}
	same, _ := revision.Compare(a, a)
	if !same.Identical || same.Classification != revision.ClassIdentical || len(same.ChangeKinds) != 0 {
		t.Fatalf("self compare must be identical: %+v", same)
	}

	// report.RevisionDiff carries the same classification.
	rd, err := report.Compare(a, d)
	if err != nil {
		t.Fatal(err)
	}
	if rd.Classification != "sample_set" || !rd.SampleSetChanged || rd.EstimatorChanged || len(rd.NewExclusions) != 2880 {
		t.Fatalf("report diff classification wrong: %+v", rd)
	}
}

func (c checkout) mustAnalyze(t *testing.T, o attribution.Options) model.Attribution {
	t.Helper()
	a, err := c.engine().Analyze(c.plan, c.snap, o)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// --- Evaluation matrix + decomposition + coordinator + archive -----------

func TestDV05EvaluationAndCoordinatorAndArchive(t *testing.T) {
	c := newCheckout(t)
	base := c.legacyOpts(4, 500)
	exp := base
	exp.Estimator = model.EstimatorClusterBootstrap
	exp.EstimatorVersion = model.VersionV1
	exp.Strategy = model.StrategyTopologyExposure
	exp.StrategyVersion = model.VersionV1

	runner := evaluation.NewRunner(c.engine(), replay.NewLedger())
	m, err := runner.Run(c.plan, c.snap, []evaluation.Variant{{Name: "base", Options: base}, {Name: "exp", Options: exp}}, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if m.Results[1].Comparison == nil || m.Results[1].Comparison.Classification != revision.ClassMixed {
		t.Fatalf("matrix classification wrong: %+v", m.Results[1].Comparison)
	}
	mp, err := runner.RunParallel(c.plan, c.snap, []evaluation.Variant{{Name: "base", Options: base}, {Name: "exp", Options: exp}}, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if mp.Results[1].Record.Result.IdentityDigest != m.Results[1].Record.Result.IdentityDigest {
		t.Fatal("parallel matrix identity mismatch")
	}
	dec, err := evaluation.Decompose(c.engine(), c.plan, c.snap, base, exp)
	if err != nil {
		t.Fatal(err)
	}
	if dec.SampleEffect >= 0 || dec.EstimatorEffect != 0 || dec.SampleEffect+dec.EstimatorEffect != dec.TotalDelta {
		t.Fatalf("decomposition wrong: %+v", dec)
	}

	// Coordinator request-id idempotency + cross-request identity reuse.
	catalog := topology.NewCatalog()
	if _, err := catalog.Add(c.graph); err != nil {
		t.Fatal(err)
	}
	plans := planner.NewRepository()
	coord := experiment.New(catalog, plans, c.store, replay.NewLedger())
	if _, _, err := coord.Create("req-create", c.plan, 100); err != nil {
		t.Fatal(err)
	}
	req := experiment.AnalysisRequest{RequestID: "an-1", PlanID: c.plan.ID, PlanRevision: c.plan.Revision, Options: base, At: 1234}
	rec1, audit1, err := coord.Analyze(req)
	if err != nil {
		t.Fatal(err)
	}
	rec2, audit2, err := coord.Analyze(req)
	if err != nil {
		t.Fatal(err)
	}
	if rec2.Receipt.ID != rec1.Receipt.ID || audit2.ID != audit1.ID {
		t.Fatal("coordinator must replay the exact remembered record/audit")
	}
	req3 := req
	req3.RequestID = "an-2"
	rec3, _, err := coord.Analyze(req3)
	if err != nil {
		t.Fatal(err)
	}
	if !rec3.Reused || rec3.Receipt.ID != rec1.Receipt.ID {
		t.Fatal("new request id with identical inputs must reuse the identity receipt")
	}
	conflict := req
	conflict.Options.Seed = 99
	if _, _, err := coord.Analyze(conflict); err == nil {
		t.Fatal("same request id with changed input must conflict")
	}

	// Archive manifest round trip with identity records.
	dir := t.TempDir()
	as := &archive.Store{Root: dir}
	manifest := archive.Manifest{Version: 2, Plans: []model.Plan{c.plan}, Replays: []replay.Record{rec1}}
	br, err := as.WriteManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	got, err := as.ReadManifest()
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Replays) != 1 || got.Replays[0].Receipt.IdentityDigest != rec1.Receipt.IdentityDigest {
		t.Fatal("archive must preserve identity receipts")
	}
	if err := archive.Verify(filepath.Join(dir), br.Files); err != nil {
		t.Fatal(err)
	}
}

// --- HTTP surface ----------------------------------------------------------

func TestDV05HTTPSurface(t *testing.T) {
	c := newCheckout(t)
	catalog := topology.NewCatalog()
	if _, err := catalog.Add(c.graph); err != nil {
		t.Fatal(err)
	}
	plans := planner.NewRepository()
	if _, err := plans.Create("bootstrap", c.plan); err != nil {
		t.Fatal(err)
	}
	srv := api.NewServer(catalog, plans, c.store, replay.NewLedger())
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	body := map[string]any{
		"plan_revision": 1,
		"pre_start":     c.pre.Start, "pre_end": c.pre.End,
		"post_start": c.post.Start, "post_end": c.post.End,
		"confidence": .95, "bootstrap_iterations": 500, "seed": 4,
		"exclude_overlap": true, "deduplicate_retries": true,
		"estimator": model.EstimatorClusterBootstrap, "estimator_version": model.VersionV1,
		"strategy": model.StrategyLegacyOverlap, "strategy_version": model.VersionV1,
	}
	raw, _ := json.Marshal(body)
	post := func(payload []byte) (int, map[string]any) {
		resp, err := http.Post(ts.URL+"/v1/plans/"+c.plan.ID+"/analyze", "application/json", bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var m map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&m)
		return resp.StatusCode, m
	}
	status, m := post(raw)
	if status != 200 {
		t.Fatalf("analyze status=%d body=%v", status, m)
	}
	res := m["result"].(map[string]any)
	if res["identity_digest"] == "" || m["receipt"].(map[string]any)["identity_digest"] != res["identity_digest"] {
		t.Fatal("HTTP record must bind identity")
	}
	status2, m2 := post(raw)
	if status2 != 200 || m2["reused"] != true {
		t.Fatalf("identical HTTP call must reuse receipt: status=%d reused=%v", status2, m2["reused"])
	}
	bad := map[string]any{}
	for k, v := range body {
		bad[k] = v
	}
	bad["estimator"] = "bogus"
	status3, m3 := post(mustJSON(t, bad))
	if status3 != 422 || !strings.Contains(m3["detail"].(string), "unknown confidence-interval method") {
		t.Fatalf("unknown estimator must 422 with explicit error: %d %v", status3, m3)
	}
	resp, err := http.Get(ts.URL + "/v1/analysis/methods")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var cat map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&cat)
	names := []string{}
	for _, e := range cat["estimators"].([]any) {
		names = append(names, e.(map[string]any)["name"].(string))
	}
	if !contains(names, model.EstimatorClusterNormal) || !contains(names, model.EstimatorLegacyDiDBootstrap) {
		t.Fatalf("method catalog incomplete: %v", names)
	}
}

// --- Root stable package surface (operator verifier) ----------------------

func TestDV05RootFacade(t *testing.T) {
	t0 := int64(1_700_000_000) * sec
	topo, err := drillvector.NewTopology(
		[]drillvector.Service{{ID: "gateway", Zone: "z1", Class: "edge", Capacity: 100}, {ID: "backend", Zone: "z2", Class: "api", Capacity: 100}},
		[]drillvector.Dependency{{From: "gateway", To: "backend", Weight: 1, SampleSize: 100, ObservedAt: t0 - sec}},
		t0-2*sec)
	if err != nil {
		t.Fatal(err)
	}
	units := []drillvector.Unit{}
	for i := 0; i < 4; i++ {
		units = append(units, drillvector.Unit{ID: "gw-z1-" + string(rune('0'+i)), ServiceID: "gateway", Zone: "z1", Class: "edge"})
	}
	for i := 0; i < 4; i++ {
		units = append(units, drillvector.Unit{ID: "be-z2-" + string(rune('0'+i)), ServiceID: "backend", Zone: "z2", Class: "api"})
	}
	plan, err := drillvector.BuildPlan(drillvector.Draft{
		ID: "dv05-root-plan", TopologyRevision: topo.Revision, Seed: 2024,
		Start: t0, End: t0 + 120*sec, Metric: "latency_ms", Units: units, TreatmentFraction: .5,
	}, topo, t0-3*sec)
	if err != nil {
		t.Fatal(err)
	}
	store := drillvector.NewEvidenceStore()
	seq := uint64(0)
	for _, u := range units {
		for phase := 0; phase < 2; phase++ {
			for i := 0; i < 6; i++ {
				ts := t0 + int64(phase)*60*sec + int64(i*10)*sec
				seq++
				if _, err := store.Append(drillvector.Evidence{
					ID:     "ev-" + u.ID + "-" + string(rune('a'+phase)) + string(rune('0'+i)),
					Source: "dv05", Sequence: seq, ObservedAt: ts, EventTime: ts,
					Kind: drillvector.RequestEvidence, ServiceID: u.ServiceID, UnitID: u.ID,
					Metric: "latency_ms", Value: 10 + float64(i)*.25, Success: true,
				}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	snap := store.Snapshot()
	opts := drillvector.AnalysisOptions{
		PreWindow:  drillvector.Window{Start: t0, End: t0 + 60*sec},
		PostWindow: drillvector.Window{Start: t0 + 60*sec, End: t0 + 120*sec},
		Confidence: .95, BootstrapIterations: 100, Seed: 1,
		ExcludeOverlap: true, MinimumPerCohort: 2,
	}
	res, err := drillvector.Analyze(topo, plan, snap, opts)
	if err != nil {
		t.Fatal(err)
	}
	if res.IdentityDigest == "" || len(res.Buckets) != 2 {
		t.Fatalf("root analyze incomplete: id=%q buckets=%d", res.IdentityDigest, len(res.Buckets))
	}
	ledger := drillvector.NewReplayLedger()
	r1, err := drillvector.ReplayAnalyze(ledger, topo, plan, snap, opts, 1)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := drillvector.ReplayAnalyze(ledger, topo, plan, snap, opts, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !r2.Reused || r1.Receipt.ID != r2.Receipt.ID {
		t.Fatal("root facade receipt reuse failed")
	}
	normal := opts
	normal.Estimator = drillvector.EstimatorClusterNormal
	normal.EstimatorVersion = drillvector.MethodVersionV1
	normal.Strategy = drillvector.StrategyLegacyOverlap
	normal.StrategyVersion = drillvector.MethodVersionV1
	rN, err := drillvector.ReplayAnalyze(ledger, topo, plan, snap, normal, 3)
	if err != nil {
		t.Fatal(err)
	}
	cmp, err := drillvector.CompareRevisions(r1.Result, rN.Result)
	if err != nil {
		t.Fatal(err)
	}
	if cmp.Classification != drillvector.RevisionEstimator || cmp.SampleSetChanged {
		t.Fatalf("root compare wrong: %q", cmp.Classification)
	}
	if _, err := drillvector.Analyze(topo, plan, snap, func() drillvector.AnalysisOptions { o := opts; o.Estimator = "nope"; return o }()); err == nil {
		t.Fatal("root surface must reject unknown methods")
	}
	matrix, mledger, err := drillvector.EvaluateVariants(topo, plan, snap, []drillvector.EvaluationVariant{
		{Name: "b", Options: opts}, {Name: "n", Options: normal},
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(matrix.Results) != 2 || len(mledger.History(plan.ID, plan.Revision)) != 2 {
		t.Fatal("root matrix/ledger shape wrong")
	}
	dec, err := drillvector.DecomposeAnalysis(topo, plan, snap, opts, normal)
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(dec.SampleEffect+dec.EstimatorEffect-dec.TotalDelta) > 1e-12 {
		t.Fatal("root decomposition must sum")
	}
}

func TestDV05NormalQuantile(t *testing.T) {
	if got := stats.NormalQuantile(.975); math.Abs(got-1.959963984540054) > 1e-8 {
		t.Fatalf("NormalQuantile(.975)=%v", got)
	}
}

func TestDV05SelectorAliases(t *testing.T) {
	c := newCheckout(t)
	canonical := c.legacyOpts(4, 500)
	canonical.Estimator = model.EstimatorClusterNormal
	canonical.EstimatorVersion = model.VersionV1
	canonical.Strategy = model.StrategyTopologyExposure
	canonical.StrategyVersion = model.VersionV1
	_, dCanon, err := attribution.IdentityOf(c.plan, c.snap, canonical)
	if err != nil {
		t.Fatal(err)
	}
	aliased := c.legacyOpts(4, 500)
	aliased.Method = model.EstimatorClusterNormal
	aliased.MethodVersion = model.VersionV1
	aliased.Contamination = model.StrategyTopologyExposure
	aliased.ContaminationVersion = model.VersionV1
	idAlias, dAlias, err := attribution.IdentityOf(c.plan, c.snap, aliased)
	if err != nil {
		t.Fatal(err)
	}
	if dAlias != dCanon || idAlias.Estimator.Name != model.EstimatorClusterNormal || idAlias.Exclusions.Contamination.Name != model.StrategyTopologyExposure {
		t.Fatalf("selector aliases must resolve to the same identity: %s vs %s", dAlias, dCanon)
	}
	// Unknown value through the alias path still fails closed.
	bad := c.legacyOpts(4, 500)
	bad.Method = "nope-ci"
	if _, err := c.engine().Analyze(c.plan, c.snap, bad); err == nil || !strings.Contains(err.Error(), "unknown confidence-interval method") {
		t.Fatalf("alias unknown method must be rejected: %v", err)
	}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func contains(xs []string, want string) bool {
	for _, x := range xs {
		if x == want {
			return true
		}
	}
	return false
}
