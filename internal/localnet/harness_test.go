package localnet

import (
	"context"
	"drillvector/internal/model"
	"net/http"
	"testing"
	"time"
)

func TestLocalHarnessPerturbation(t *testing.T) {
	h := New()
	if err := h.Start("svc", Behavior{Status: http.StatusOK, Payload: "ok"}); err != nil {
		t.Fatal(err)
	}
	defer h.Close(context.Background())
	now := time.Now().UnixNano()
	if err := h.Apply("svc", model.Perturbation{ID: "down", ServiceID: "svc", Kind: model.Unavailable, Magnitude: 1, Start: now - 1, End: now + int64(time.Second)}); err != nil {
		t.Fatal(err)
	}
	r, err := h.Request(context.Background(), "svc", "r1")
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != http.StatusServiceUnavailable || !r.Perturbed {
		t.Fatalf("receipt=%#v", r)
	}
}
