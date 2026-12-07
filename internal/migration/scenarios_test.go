package migration

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"drillvector/internal/model"
	"drillvector/internal/observe"
)

const dvsharedV1 = `{"timestamp_ms":1800000000000,"service":"checkout","unit":"checkout-z0-0","request":"r-only-1","latency_ms":10,"status":200,"metric":"latency_ms"}
{"timestamp_ms":1800000001000,"service":"checkout","unit":"checkout-z0-0","request":"r-shared","latency_ms":20,"status":200,"metric":"latency_ms"}
{"timestamp_ms":1800000002000,"service":"checkout","unit":"checkout-z0-0","request":"r-only-3","latency_ms":30,"status":200,"metric":"latency_ms"}
`

func TestLogicalConflictMergeIsDeterministic(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "shared.jsonl")
	dvwriteFile(t, src, dvsharedV1, 0o644)
	journal := filepath.Join(dir, "merge.v2.jsonl")
	// A live v2 write for the same logical request exists before backfill.
	// Its event time is earlier than the legacy row, so it is the canonical
	// projection under the stable ordering.
	dvseedLiveWrite(t, journal, "r-shared", 1_700_000_000_000_000_000)

	cfg := DefaultConfig(src, journal)
	cfg.StateDir = filepath.Join(dir, "merge.state")
	cfg.LockSourceAfterDone = false
	res, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatalf("merge Run: %v", err)
	}
	if len(res.Merged) != 1 {
		t.Fatalf("expected 1 merge record, got %d: %+v", len(res.Merged), res.Merged)
	}
	mr := res.Merged[0]
	if mr.LogicalRequest != "r-shared" || mr.Resolution != "deterministic-siblings" {
		t.Fatalf("bad merge record: %+v", mr)
	}
	if mr.Canonical.EvidenceID != "live-r-shared" {
		t.Fatalf("canonical should be the earlier live write, got %+v", mr.Canonical)
	}
	if len(mr.Members) != 2 || len(mr.BackfillIDs) != 1 || len(mr.LiveIDs) != 1 {
		t.Fatalf("merge members wrong: %+v", mr)
	}
	if mr.Members[0].EvidenceID != "live-r-shared" || mr.Members[1].Origin != "v1-backfill" {
		t.Fatalf("members not deterministically ordered: %+v", mr.Members)
	}
	store := dvassertJournalPositions(t, journal, "legacy-v1", 3)
	if store.Count() != 4 {
		t.Fatalf("journal count=%d want 4 (3 backfill + 1 live)", store.Count())
	}
	// Reconciliation is a pure deterministic function of the ledger.
	again := BuildMergeRecords(store.Snapshot().Events, "legacy-v1")
	if len(again) != 1 || again[0].Canonical.EvidenceID != mr.Canonical.EvidenceID {
		t.Fatalf("reconciliation not deterministic: %+v", again)
	}
	canonical, ok := CanonicalLogicalRequest(store.Snapshot().Events, "r-shared")
	if !ok || canonical.ID != "live-r-shared" {
		t.Fatalf("canonical projection wrong: ok=%v id=%s", ok, canonical.ID)
	}
	if res.Watermark.MergedRequests != 1 || len(res.Watermark.Merges) != 1 {
		t.Fatalf("watermark missing merge summary: %+v", res.Watermark)
	}
}

func TestLogicalConflictRejectStopsBeforeCollisionAndResumesWithSamePolicy(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "shared.jsonl")
	dvwriteFile(t, src, dvsharedV1, 0o644)
	journal := filepath.Join(dir, "reject.v2.jsonl")
	dvseedLiveWrite(t, journal, "r-shared", 1_700_000_000_000_000_000)

	cfg := DefaultConfig(src, journal)
	cfg.StateDir = filepath.Join(dir, "reject.state")
	cfg.LockSourceAfterDone = false
	cfg.Policy.LogicalConflict = observe.LogicalConflictReject

	_, err := Run(context.Background(), cfg)
	var lce *observe.LogicalConflictError
	if !errors.As(err, &lce) {
		t.Fatalf("expected LogicalConflictError, got %v", err)
	}
	if lce.LogicalRequest != "r-shared" || len(lce.Existing) != 1 {
		t.Fatalf("conflict payload wrong: %+v", lce)
	}
	if _, statErr := os.Stat(filepath.Join(cfg.StateDir, WatermarkFileName)); !os.IsNotExist(statErr) {
		t.Fatal("rejected batch must not publish watermark")
	}
	store, err := observe.Open(journal)
	if err != nil {
		t.Fatal(err)
	}
	// Line 1 (r-only-1) is durable; the colliding line 2 and tail line 3
	// were never appended.
	if store.Count() != 2 {
		t.Fatalf("count after reject=%d want 2 (live + line1)", store.Count())
	}
	if _, ok := store.PositionReceipt("legacy-v1", 2); ok {
		t.Fatal("colliding position 2 must not exist")
	}
	if _, ok := store.PositionReceipt("legacy-v1", 3); ok {
		t.Fatal("tail position 3 must not exist")
	}

	// Same pinned reject policy reproduces the conflict without duplicating
	// line 1.
	_, err = Run(context.Background(), cfg)
	if !errors.As(err, &lce) {
		t.Fatalf("resume should hit the same conflict, got %v", err)
	}
	store, _ = observe.Open(journal)
	if store.Count() != 2 {
		t.Fatalf("retry duplicated evidence: count=%d", store.Count())
	}

	// Changing the resolution policy requires a new batch state directory;
	// the existing journal prefix is reused and the tail completes under merge.
	mergeCfg := DefaultConfig(src, journal)
	mergeCfg.StateDir = filepath.Join(dir, "merge-after-reject.state")
	mergeCfg.LockSourceAfterDone = false
	res, err := Run(context.Background(), mergeCfg)
	if err != nil {
		t.Fatalf("new merge batch: %v", err)
	}
	if res.AlreadyConfirmed != 1 || res.Appended != 2 {
		t.Fatalf("merge-after-reject counts: confirmed=%d appended=%d", res.AlreadyConfirmed, res.Appended)
	}
	dvassertJournalPositions(t, journal, "legacy-v1", 3)
}

func TestConcurrentLiveWriteDuringMigrationMergesAtomically(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "concurrent.jsonl")
	content := dvgenerateV1(6)
	dvwriteFile(t, src, content, 0o644)
	journal := filepath.Join(dir, "concurrent.v2.jsonl")
	store, err := observe.Open(journal)
	if err != nil {
		t.Fatal(err)
	}
	cfg := DefaultConfig(src, journal)
	cfg.StateDir = filepath.Join(dir, "concurrent.state")
	cfg.LockSourceAfterDone = false
	cfg.Store = store
	cfg.Hooks.BeforeRecord = func(seq uint64, rec observe.V1Record) error {
		if seq != 3 {
			return nil
		}
		// A new v2 writer appends the same logical request while the
		// migration line is about to be processed.
		live := model.Evidence{
			ID: "live-concurrent-3", Source: "live-api", Sequence: 100,
			ObservedAt: rec.TimestampMS * 1_000_000, EventTime: rec.TimestampMS * 1_000_000,
			Kind: model.RequestEvidence, ServiceID: "svc-0", UnitID: "u-0",
			LogicalRequest: rec.Request, Attempt: 2, Metric: "latency_ms",
			Value: 123.4, Success: true,
		}
		_, err := store.Append(live)
		return err
	}
	res, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatalf("concurrent run: %v", err)
	}
	if len(res.Merged) != 1 || res.Merged[0].LogicalRequest != "req-0003" {
		t.Fatalf("expected one concurrent merge for req-0003, got %+v", res.Merged)
	}
	if store.Count() != 7 {
		t.Fatalf("store count=%d want 7 (6 backfill + 1 live)", store.Count())
	}
	if err := store.Verify(); err != nil {
		t.Fatal(err)
	}
}

func TestSourceLockAndRollbackReceiptAndCopy(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "locked.jsonl")
	dvwriteFile(t, src, dvsampleV1, 0o644)
	journal := filepath.Join(dir, "locked.v2.jsonl")
	cfg := DefaultConfig(src, journal) // LockSourceAfterDone defaults true
	res, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !res.SourceReadOnly {
		t.Fatal("result should report source read-only")
	}
	info, err := os.Stat(src)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o222 != 0 {
		t.Fatalf("source mode %o still writable", info.Mode().Perm())
	}
	if f, err := os.OpenFile(src, os.O_WRONLY, 0); err == nil {
		_ = f.Close()
		t.Fatal("opening read-only source for write must fail")
	}

	copyTo := filepath.Join(dir, "rollback-copy.jsonl")
	receipt, err := VerifyRollback(RollbackConfig{SourcePath: src, StateDir: cfg.StateDir, CopyTo: copyTo})
	if err != nil {
		t.Fatalf("VerifyRollback: %v", err)
	}
	if !receipt.DigestMatchesBatch || !receipt.WatermarkPublished || !receipt.OriginalBytesReadable {
		t.Fatalf("rollback receipt incomplete: %+v", receipt)
	}
	if receipt.CopySHA256 != res.Source.SHA256 {
		t.Fatalf("copy digest %s != pinned %s", receipt.CopySHA256, res.Source.SHA256)
	}
	copied, err := os.ReadFile(copyTo)
	if err != nil {
		t.Fatal(err)
	}
	original, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	if string(copied) != string(original) || string(original) != dvsampleV1 {
		t.Fatal("rollback copy is not the original bytes")
	}

	// State directory can also be derived from the journal path.
	receipt2, err := VerifyRollback(RollbackConfig{SourcePath: src, JournalPath: journal})
	if err != nil {
		t.Fatal(err)
	}
	if receipt2.BatchID != res.BatchID {
		t.Fatalf("derived state dir did not find batch: %+v", receipt2)
	}
}

func TestMigrationMappingMatchesLegacyImportByteForByte(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "in.jsonl")
	dvwriteFile(t, src, dvsampleV1, 0o644)

	legacyJournal := filepath.Join(dir, "legacy-import.v2.jsonl")
	legacyStore, err := observe.Open(legacyJournal)
	if err != nil {
		t.Fatal(err)
	}
	in, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacyStore.ImportV1(in, "legacy-v1"); err != nil {
		t.Fatal(err)
	}
	in.Close()

	migJournal := filepath.Join(dir, "batch-migrate.v2.jsonl")
	cfg := DefaultConfig(src, migJournal)
	cfg.StateDir = filepath.Join(dir, "parity.state")
	cfg.LockSourceAfterDone = false
	if _, err := Run(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}

	legacyBytes, err := os.ReadFile(legacyJournal)
	if err != nil {
		t.Fatal(err)
	}
	migBytes, err := os.ReadFile(migJournal)
	if err != nil {
		t.Fatal(err)
	}
	if string(legacyBytes) != string(migBytes) {
		t.Fatalf("batch migration journal diverges from legacy ImportV1 output\nlegacy:\n%s\nmig:\n%s", legacyBytes, migBytes)
	}
}

func TestEmptySourcePublishesWatermark(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "empty.jsonl")
	dvwriteFile(t, src, "\n  \n", 0o644)
	cfg := DefaultConfig(src, filepath.Join(dir, "empty.v2.jsonl"))
	cfg.StateDir = filepath.Join(dir, "empty.state")
	cfg.LockSourceAfterDone = false
	res, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if res.Source.Records != 0 || res.Appended != 0 || res.Watermark.RecordsCommitted != 0 {
		t.Fatalf("empty source result: %+v", res)
	}
	report, err := LoadStatus(cfg.StateDir)
	if err != nil || report.Status != StateCompleted {
		t.Fatalf("empty batch status: %+v err=%v", report, err)
	}
}

func TestStatusAbsentAndBadStateDir(t *testing.T) {
	report, err := LoadStatus(filepath.Join(t.TempDir(), "does-not-exist"))
	if err != nil {
		t.Fatal(err)
	}
	if report.Status != "absent" {
		t.Fatalf("status=%s", report.Status)
	}
	if _, err := VerifyRollback(RollbackConfig{}); !errors.Is(err, ErrMissingSource) {
		t.Fatalf("expected ErrMissingSource, got %v", err)
	}
}

func TestMergeGroupHelpersIgnoreEmptyAndOrderStably(t *testing.T) {
	events := []model.Evidence{
		{ID: "a", Source: "legacy-v1", Sequence: 2, EventTime: 30, LogicalRequest: "g"},
		{ID: "b", Source: "live", Sequence: 1, EventTime: 10, LogicalRequest: "g"},
		{ID: "c", Source: "legacy-v1", Sequence: 1, EventTime: 20, LogicalRequest: "g"},
		{ID: "d", Source: "legacy-v1", Sequence: 9, EventTime: 40, LogicalRequest: "solo-legacy"},
	}
	recs := BuildMergeRecords(events, "legacy-v1")
	if len(recs) != 1 {
		t.Fatalf("expected one cross-source group, got %d", len(recs))
	}
	if recs[0].Canonical.EvidenceID != "b" {
		t.Fatalf("canonical must be earliest event, got %s", recs[0].Canonical.EvidenceID)
	}
	ordered := []string{recs[0].Members[0].EvidenceID, recs[0].Members[1].EvidenceID, recs[0].Members[2].EvidenceID}
	if strings.Join(ordered, ",") != "b,c,a" {
		t.Fatalf("member order %v", ordered)
	}
	if _, ok := CanonicalLogicalRequest(events, "missing"); ok {
		t.Fatal("missing group should return false")
	}
}
