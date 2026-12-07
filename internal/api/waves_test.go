package api_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"drillvector/internal/api"
	"drillvector/internal/observe"
	"drillvector/internal/planner"
	"drillvector/internal/replay"
	"drillvector/internal/scenario"
	"drillvector/internal/scheduler"
	"drillvector/internal/topology"
	"drillvector/internal/waves"
)

func newWaveTestServer(t *testing.T) (*api.Server, scenario.WaveDrill) {
	t.Helper()
	start := int64(1_800_000_000) * scenario.Second
	drill, err := scenario.BuildWaveDrill(start)
	if err != nil {
		t.Fatal(err)
	}
	store := observe.NewMemory()
	sim := scheduler.WaveSimulator{
		Store: store,
		Config: scheduler.WaveConfig{
			Tick: scenario.Second, Ticks: scenario.WaveTickCount, Start: drill.Start, Seed: 20261207,
			Profiles: drill.Profiles, RetryFailures: true, MaxAttempts: 2, ControlUnits: drill.ControlUnits,
		},
		Rollouts: drill.Rollouts,
	}
	if _, err := sim.Run(); err != nil {
		t.Fatal(err)
	}
	catalog := topology.NewCatalog()
	if _, err := catalog.Add(drill.Graph); err != nil {
		t.Fatal(err)
	}
	plans := planner.NewRepository()
	if _, err := plans.Create("wave-api-bootstrap", drill.Plan); err != nil {
		t.Fatal(err)
	}
	srv := api.NewServer(catalog, plans, store, replay.NewLedger())
	srv.Waves = drill.Book
	return srv, drill
}

func serveJSON(t *testing.T, h http.Handler, method, target string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var rd *bytes.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rd = bytes.NewReader(raw)
	} else {
		rd = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, target, rd)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestWaveHTTPEndpoints(t *testing.T) {
	srv, drill := newWaveTestServer(t)
	h := srv.Handler()

	// GET facts returns the twelve immutable lifecycle facts.
	rec := serveJSON(t, h, http.MethodGet, "/v1/waves/facts", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET facts status=%d body=%s", rec.Code, rec.Body.String())
	}
	var bookSnap waves.BookSnapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &bookSnap); err != nil {
		t.Fatal(err)
	}
	if bookSnap.Count != 12 || bookSnap.Generation != 12 {
		t.Fatalf("book snapshot count=%d gen=%d", bookSnap.Count, bookSnap.Generation)
	}

	// POST analyze runs all four waves through the HTTP contract.
	analyzeBody := map[string]any{
		"pre_duration_ns":      30 * scenario.Second,
		"post_duration_ns":     40 * scenario.Second,
		"confidence":           .95,
		"bootstrap_iterations": 200,
		"seed":                 7,
		"deduplicate_retries":  true,
		"minimum_per_cohort":   2,
	}
	rec = serveJSON(t, h, http.MethodPost, "/v1/plans/"+drill.Plan.ID+"/waves/analyze", analyzeBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("wave analyze status=%d body=%s", rec.Code, rec.Body.String())
	}
	var report waves.Report
	if err := json.Unmarshal(rec.Body.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Results) != 4 || !report.Passed {
		t.Fatalf("report results=%d passed=%v", len(report.Results), report.Passed)
	}
	d := report.Results[3] // specs ordered wave-a..wave-d; results follow wave order
	if d.WaveID != "wave-d" || d.Status != waves.StatusAborted || !d.Complete {
		t.Fatalf("wave-d over HTTP wrong: %+v", d)
	}
	if len(d.TreatmentUnits) != 2 || len(d.ControlUnits) != 6 {
		t.Fatalf("wave-d cohorts over HTTP wrong: treat=%v ctrl=%v", d.TreatmentUnits, d.ControlUnits)
	}

	// Appending a new immutable fact advances the book generation.
	newFact := waves.Fact{
		ID: "fact-wave-e-declared", Source: "api-operator", Sequence: 1,
		Type: waves.FactDeclared, WaveID: "wave-e", Index: 5, ServiceID: "payment",
		PerturbationID: "wave-e-payment-delay", Kind: "latency", Magnitude: 35,
		EventTime: drill.Start + 400*scenario.Second, Units: []string{"payment-z0-0", "payment-z1-0"},
	}
	rec = serveJSON(t, h, http.MethodPost, "/v1/waves/facts", newFact)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST fact status=%d body=%s", rec.Code, rec.Body.String())
	}
	var receipt waves.Receipt
	if err := json.Unmarshal(rec.Body.Bytes(), &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.Generation != 13 {
		t.Fatalf("new fact generation=%d want 13", receipt.Generation)
	}

	// Analyze pinned at book generation 12 still sees exactly four waves;
	// the appended late fact only affects a new unpinned result.
	analyzeBody["book_generation"] = 12
	rec = serveJSON(t, h, http.MethodPost, "/v1/plans/"+drill.Plan.ID+"/waves/analyze", analyzeBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("pinned wave analyze status=%d body=%s", rec.Code, rec.Body.String())
	}
	var pinned waves.Report
	if err := json.Unmarshal(rec.Body.Bytes(), &pinned); err != nil {
		t.Fatal(err)
	}
	if pinned.BookGeneration != 12 || len(pinned.Results) != 4 {
		t.Fatalf("pinned report gen=%d results=%d", pinned.BookGeneration, len(pinned.Results))
	}

	// The classic endpoints still work alongside the wave routes.
	rec = serveJSON(t, h, http.MethodGet, "/healthz", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("health status=%d", rec.Code)
	}
}

func TestWaveHTTPEndpointsUnconfiguredBook(t *testing.T) {
	catalog := topology.NewCatalog()
	plans := planner.NewRepository()
	srv := api.NewServer(catalog, plans, observe.NewMemory(), replay.NewLedger())
	rec := serveJSON(t, srv.Handler(), http.MethodGet, "/v1/waves/facts", nil)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 without wave book, got %d", rec.Code)
	}
}
