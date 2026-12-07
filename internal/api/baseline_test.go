package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"drillvector/internal/baseline"
	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/planner"
	"drillvector/internal/replay"
	"drillvector/internal/scenario"
	"drillvector/internal/scheduler"
	"drillvector/internal/topology"
)

func buildBaselineServer(t *testing.T) (*Server, model.Plan, model.Window, model.Window) {
	t.Helper()
	start := int64(1_800_000_000) * scenario.Second
	sc, err := scenario.BuildCheckout(start)
	if err != nil {
		t.Fatal(err)
	}
	store := observe.NewMemory()
	sim := scheduler.Simulator{Graph: sc.Graph, Plan: sc.Plan, Store: store, Config: scheduler.Config{Tick: scenario.Second, Ticks: 120, Seed: 99, Profiles: sc.Profiles, RetryFailures: true, MaxAttempts: 2}}
	if _, err := sim.Run(); err != nil {
		t.Fatal(err)
	}
	catalog := topology.NewCatalog()
	if _, err := catalog.Add(sc.Graph); err != nil {
		t.Fatal(err)
	}
	plans := planner.NewRepository()
	if _, err := plans.Create("bootstrap", sc.Plan); err != nil {
		t.Fatal(err)
	}
	server := NewServer(catalog, plans, store, replay.NewLedger(), baseline.NewLedger())
	pre := model.Window{Start: start, End: start + 60*scenario.Second}
	post := model.Window{Start: start + 60*scenario.Second, End: start + 120*scenario.Second}
	return server, sc.Plan, pre, post
}

func TestBaselineCorrectEndpointAndIdempotentRevision(t *testing.T) {
	server, plan, pre, post := buildBaselineServer(t)
	body := map[string]any{
		"plan_revision":       plan.Revision,
		"reference_id":        "checkout-baseline",
		"baseline_service_id": "checkout",
		"pre_start":           pre.Start,
		"pre_end":             pre.End,
		"post_start":          post.Start,
		"post_end":            post.End,
		"minimum_samples":     2,
	}
	call := func() map[string]any {
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "/v1/plans/"+plan.ID+"/baseline-correct", bytes.NewReader(raw))
		rec := httptest.NewRecorder()
		server.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	first := call()
	if int(first["revision"].(float64)) != 1 {
		t.Fatalf("first revision=%v", first["revision"])
	}
	// Replaying identical frozen inputs returns the same revision, not a new one.
	again := call()
	if again["revision"] != first["revision"] {
		t.Fatalf("correction must be idempotent: %v vs %v", again["revision"], first["revision"])
	}
	report := first["report"].(map[string]any)
	ref := report["reference"].(map[string]any)
	if ref["digest"] == "" || report["digest"] == "" {
		t.Fatal("reference and report must be content-addressed")
	}
	if int(report["uncorrectable"].(float64)) != 0 {
		t.Fatalf("checkout baseline should be correctable: %s", recBody(report))
	}
	// History endpoint returns the chain keyed by the frozen reference digest.
	histReq := httptest.NewRequest(http.MethodGet, "/v1/plans/"+plan.ID+"/baseline-corrections?plan_revision=1&reference_digest="+ref["digest"].(string), nil)
	histRec := httptest.NewRecorder()
	server.Handler().ServeHTTP(histRec, histReq)
	if histRec.Code != http.StatusOK {
		t.Fatalf("history status=%d", histRec.Code)
	}
	var hist map[string]any
	if err := json.Unmarshal(histRec.Body.Bytes(), &hist); err != nil {
		t.Fatal(err)
	}
	if len(hist["revisions"].([]any)) != 1 {
		t.Fatalf("history=%v", hist["revisions"])
	}
}

func TestBaselineCorrectEndpointRejectsUncoveredReference(t *testing.T) {
	server, plan, pre, post := buildBaselineServer(t)
	body := map[string]any{
		"plan_revision":       plan.Revision,
		"reference_id":        "edge-baseline",
		"baseline_service_id": "edge",
		"pre_start":           pre.Start,
		"pre_end":             pre.End,
		"post_start":          post.Start,
		"post_end":            post.End,
		"minimum_samples":     2,
	}
	raw, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/v1/plans/"+plan.ID+"/baseline-correct", bytes.NewReader(raw))
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("uncorrectable is a report, not an HTTP error: status=%d", rec.Code)
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	report := out["report"].(map[string]any)
	if int(report["correctable"].(float64)) != 0 || int(report["uncorrectable"].(float64)) == 0 {
		t.Fatalf("expected all buckets uncorrectable: %s", recBody(report))
	}
	for _, b := range report["buckets"].([]any) {
		bucket := b.(map[string]any)
		if bucket["status"] != baseline.StatusUncorrectable ||
			bucket["reason"] != baseline.ReasonBaselineCoverage ||
			bucket["common_drift"].(float64) != 0 {
			t.Fatalf("bucket must stay uncorrected: %v", bucket)
		}
	}
}

func TestBaselineHistoryRequiresReferenceDigest(t *testing.T) {
	server, plan, _, _ := buildBaselineServer(t)
	req := httptest.NewRequest(http.MethodGet, "/v1/plans/"+plan.ID+"/baseline-corrections?plan_revision=1", nil)
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d", rec.Code)
	}
}

func recBody(report map[string]any) string {
	raw, _ := json.Marshal(report)
	return string(raw)
}
