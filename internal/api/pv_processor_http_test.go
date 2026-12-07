package api_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"drillvector/internal/api"
	"drillvector/internal/observe"
	"drillvector/internal/processor"
	"drillvector/internal/replay"
)

func pvAPIPost(t *testing.T, url string, body map[string]any) (int, map[string]any) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(url, "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestAPIProcessorEndpointIdempotencyConflict(t *testing.T) {
	store := observe.NewMemory()
	p := processor.NewMemory(store, nil)
	srv := api.NewServer(nil, nil, store, replay.NewLedger())
	srv.Processor = p
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	body := map[string]any{
		"logical_request": "api-1", "attempt": 1, "source": "api-src",
		"service_id": "svc", "unit_id": "u1", "metric": "latency_ms",
		"event_time":      int64(1_700_000_000_000_000_000),
		"perturbation_id": "pay-delay",
		"result":          map[string]any{"status": 200, "success": true, "latency_ms": 12.5, "value": 12.5},
	}
	status, out := pvAPIPost(t, ts.URL+"/v1/processor/attempts", body)
	if status != http.StatusCreated {
		t.Fatalf("first commit status=%d body=%v", status, out)
	}
	if gen, _ := out["generation"].(float64); gen != 1 {
		t.Fatalf("generation=%v want 1", out["generation"])
	}
	if out["duplicate"] == true {
		t.Fatal("first commit must not be duplicate")
	}

	status, out = pvAPIPost(t, ts.URL+"/v1/processor/attempts", body)
	if status != http.StatusOK {
		t.Fatalf("resend status=%d body=%v", status, out)
	}
	if out["duplicate"] != true || out["generation"] != float64(1) {
		t.Fatalf("resend should return first receipt: %v", out)
	}
	if id, ok := out["id"].(string); !ok || id == "" {
		t.Fatalf("receipt id missing: %v", out)
	}

	bad := map[string]any{}
	for k, v := range body {
		bad[k] = v
	}
	bad["result"] = map[string]any{"status": 503, "success": false, "latency_ms": 99, "value": 99}
	status, out = pvAPIPost(t, ts.URL+"/v1/processor/attempts", bad)
	if status != http.StatusConflict {
		t.Fatalf("conflicting resend status=%d body=%v", status, out)
	}

	resp, err := http.Get(ts.URL + "/v1/processor/receipts")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var list struct {
		Receipts []map[string]any `json:"receipts"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
		t.Fatal(err)
	}
	if len(list.Receipts) != 1 {
		t.Fatalf("expected exactly one committed receipt, got %d", len(list.Receipts))
	}
	if store.Count() != 1 {
		t.Fatalf("store count=%d want 1", store.Count())
	}
}

func TestAPIProcessorEndpointUnconfigured(t *testing.T) {
	srv := api.NewServer(nil, nil, observe.NewMemory(), replay.NewLedger())
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	status, _ := pvAPIPost(t, ts.URL+"/v1/processor/attempts", map[string]any{
		"logical_request": "x", "service_id": "s", "unit_id": "u", "event_time": 1,
		"result": map[string]any{"status": 200, "success": true},
	})
	if status != http.StatusServiceUnavailable {
		t.Fatalf("unconfigured processor status=%d want 503", status)
	}
}
