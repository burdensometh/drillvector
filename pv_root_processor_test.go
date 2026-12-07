package drillvector_test

import (
	"context"
	"path/filepath"
	"testing"

	dv "drillvector"
)

func TestRootProcessorCommitReceiptContract(t *testing.T) {
	ctx := context.Background()
	store := dv.NewEvidenceStore()
	p := dv.NewProcessor(store, nil)

	cmd := dv.ProcessorCommand{
		LogicalRequest: "root-order", Attempt: 1, Source: "root-src",
		ServiceID: "checkout", UnitID: "checkout-z0-0", Metric: "latency_ms",
		EventTime:      1_700_000_000_000_000_000,
		PerturbationID: "payment-delay",
		Result:         &dv.ProcessorResult{Status: 200, Success: true, LatencyMS: 24, Value: 24},
	}
	r1, err := p.Submit(ctx, cmd)
	if err != nil {
		t.Fatal(err)
	}
	if r1.Generation != 1 || r1.Duplicate || r1.LogicalRequest != "root-order" || r1.PerturbationID != "payment-delay" {
		t.Fatalf("root receipt wrong: %+v", r1)
	}
	r2, err := p.Submit(ctx, cmd)
	if err != nil || !r2.Duplicate || r2.Generation != r1.Generation || r2.ID != r1.ID {
		t.Fatalf("root resend wrong: %+v %v", r2, err)
	}
	bad := cmd
	bad.Result = &dv.ProcessorResult{Status: 503, Success: false, LatencyMS: 77, Value: 77}
	if _, err := p.Submit(ctx, bad); !dv.IsProcessorConflict(err) {
		t.Fatalf("root conflict expected, got %v", err)
	}
	if snap := store.Snapshot(); snap.Count != 1 || snap.Generation != 1 {
		t.Fatalf("root snapshot count=%d gen=%d", snap.Count, snap.Generation)
	}

	// Durable root constructors recover across a reopen.
	dir := t.TempDir()
	evPath := filepath.Join(dir, "evidence.v2.jsonl")
	rcPath := filepath.Join(dir, "receipts.v1.jsonl")
	es, err := dv.OpenEvidenceStore(evPath)
	if err != nil {
		t.Fatal(err)
	}
	dp, err := dv.OpenProcessor(rcPath, es, nil)
	if err != nil {
		t.Fatal(err)
	}
	dcmd := dv.ProcessorCommand{
		LogicalRequest: "durable-root", Attempt: 1, Source: "root-src",
		ServiceID: "payment", UnitID: "payment-z1-2", Metric: "latency_ms",
		EventTime: 1_700_000_001_000_000_000,
		Result:    &dv.ProcessorResult{Status: 200, Success: true, LatencyMS: 30, Value: 30},
	}
	if _, err := dp.Submit(ctx, dcmd); err != nil {
		t.Fatal(err)
	}
	es2, err := dv.OpenEvidenceStore(evPath)
	if err != nil {
		t.Fatal(err)
	}
	dp2, err := dv.OpenProcessor(rcPath, es2, nil)
	if err != nil {
		t.Fatal(err)
	}
	rr, err := dp2.Submit(ctx, dcmd)
	if err != nil {
		t.Fatal(err)
	}
	if !rr.Duplicate || rr.Generation != 1 {
		t.Fatalf("durable root recovery resend wrong: %+v", rr)
	}
	if es2.Snapshot().Count != 1 {
		t.Fatalf("durable evidence count=%d want 1", es2.Snapshot().Count)
	}
}
