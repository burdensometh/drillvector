package drillvector_test

import (
	"os"
	"path/filepath"
	"testing"

	"drillvector"
)

// TestMigrationFacade exercises the stable root-package surface that an
// operator-side verifier can call without importing internal packages.
func TestMigrationFacade(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "legacy.jsonl")
	content := `{"timestamp_ms":1800000000000,"service":"checkout","unit":"u","request":"old-001","latency_ms":18.5,"status":200,"metric":"latency_ms"}
{"timestamp_ms":1800000001000,"service":"payment","unit":"u","request":"old-002","latency_ms":27,"status":503,"metric":"latency_ms"}
`
	if err := os.WriteFile(src, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	journal := filepath.Join(dir, "ledger.v2.jsonl")

	cfg := drillvector.DefaultMigrationConfig(src, journal)
	cfg.LockSourceAfterDone = false
	res, err := drillvector.MigrateV1(cfg)
	if err != nil {
		t.Fatalf("MigrateV1: %v", err)
	}
	if res.Status != "completed" || res.Appended != 2 {
		t.Fatalf("unexpected result: %+v", res)
	}
	state, err := drillvector.MigrationState(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	if state.Status != "completed" || state.Watermark == nil {
		t.Fatalf("state: %+v", state)
	}
	receipt, err := drillvector.VerifyMigrationRollback(drillvector.MigrationRollbackConfig{
		SourcePath: src, StateDir: cfg.StateDir,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !receipt.DigestMatchesBatch || !receipt.WatermarkPublished {
		t.Fatalf("rollback receipt: %+v", receipt)
	}

	// The old read/import entry through the root facade still works against
	// the same checksummed ledger and reports the legacy status attribute.
	store, err := drillvector.OpenEvidenceStore(journal)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Verify(); err != nil {
		t.Fatal(err)
	}
	snap := store.Snapshot()
	if snap.Count != 2 {
		t.Fatalf("count=%d", snap.Count)
	}
	var saw503 bool
	for _, e := range snap.Events {
		if e.Attributes["status"] == "503" && !e.Success {
			saw503 = true
		}
	}
	if !saw503 {
		t.Fatal("legacy status policy not preserved through facade ledger")
	}

	// Deterministic merge helper is reachable from the root package.
	groups := drillvector.BuildMigrationMergeGroups(snap.Events, cfg.Policy.SourceIdentity)
	if len(groups) != 0 {
		t.Fatalf("unexpected merges for distinct requests: %+v", groups)
	}

	// Re-running through the facade is the idempotent completion check.
	res2, err := drillvector.MigrateV1(cfg)
	if err != nil || res2.Appended != 0 || res2.AlreadyConfirmed != 2 {
		t.Fatalf("facade rerun: res=%+v err=%v", res2, err)
	}
	if res2.Watermark == nil || len(res2.Watermark.Digest) != 64 {
		t.Fatalf("watermark digest invalid: %+v", res2.Watermark)
	}
}
