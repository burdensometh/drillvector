package migration

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"drillvector/internal/model"
	"drillvector/internal/observe"
)

const dvsampleV1 = `{"timestamp_ms":1800000000000,"service":"checkout","unit":"checkout-z0-0","request":"old-001","latency_ms":18.5,"status":200,"metric":"latency_ms"}
{"timestamp_ms":1800000001000,"service":"payment","unit":"payment-z0-0","request":"old-002","latency_ms":27.0,"status":200,"metric":"latency_ms"}
{"timestamp_ms":1800000002000,"service":"payment","unit":"payment-z1-0","request":"old-003","latency_ms":66.0,"status":503,"metric":"latency_ms"}
{"timestamp_ms":1800000003000,"service":"checkout","unit":"checkout-z1-0","request":"old-004","latency_ms":21.2,"status":200,"metric":"latency_ms"}

`

func dvwriteFile(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
}

func dvsha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func dvnewTestConfig(t *testing.T, dir, name string, lock bool) Config {
	t.Helper()
	src := filepath.Join(dir, name+".v1.jsonl")
	journal := filepath.Join(dir, name+".v2.jsonl")
	cfg := DefaultConfig(src, journal)
	cfg.LockSourceAfterDone = lock
	return cfg
}

func dvassertJournalPositions(t *testing.T, journal, source string, n int) *observe.Store {
	t.Helper()
	store, err := observe.Open(journal)
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	if err := store.Verify(); err != nil {
		t.Fatalf("verify journal: %v", err)
	}
	for seq := uint64(1); seq <= uint64(n); seq++ {
		if _, ok := store.PositionReceipt(source, seq); !ok {
			t.Fatalf("position %s/%d missing", source, seq)
		}
	}
	return store
}

func TestRunHappyPathPinsDigestAndPublishesWatermark(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "in.jsonl")
	dvwriteFile(t, src, dvsampleV1, 0o644)
	cfg := dvnewTestConfig(t, dir, "happy", false)
	cfg.SourcePath = src

	res, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Status != StateCompleted || res.Appended != 4 || res.AlreadyConfirmed != 0 {
		t.Fatalf("unexpected result: %+v", res)
	}
	if res.BatchID == "" || res.Watermark == nil {
		t.Fatalf("batch/watermark missing: %+v", res)
	}
	raw, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != dvsampleV1 {
		t.Fatal("source bytes were modified by migration")
	}
	if res.Source.SHA256 != dvsha256Hex([]byte(dvsampleV1)) {
		t.Fatalf("pinned digest %s != actual %s", res.Source.SHA256, dvsha256Hex([]byte(dvsampleV1)))
	}
	report, err := LoadStatus(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	if report.Status != StateCompleted || report.Watermark == nil || report.Batch == nil {
		t.Fatalf("status report: %+v", report)
	}
	store := dvassertJournalPositions(t, cfg.JournalPath, "legacy-v1", 4)
	snap := store.Snapshot()
	if snap.Count != 4 || snap.Generation != 4 {
		t.Fatalf("snapshot count=%d gen=%d", snap.Count, snap.Generation)
	}
	if res.Watermark.Journal.Digest != snap.Digest || res.Watermark.Journal.Generation != 4 {
		t.Fatalf("watermark journal head %+v does not match snapshot %+v", res.Watermark.Journal, map[string]any{"digest": snap.Digest, "gen": snap.Generation})
	}
	if _, err := os.Stat(filepath.Join(cfg.StateDir, BatchFileName)); err != nil {
		t.Fatalf("batch manifest missing: %v", err)
	}
	if entries, err := os.ReadDir(cfg.StateDir); err != nil {
		t.Fatal(err)
	} else {
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".drillvector-") {
				t.Fatalf("temp file left behind: %s", e.Name())
			}
		}
	}
}

func TestRerunCompletedBatchIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "in.jsonl")
	dvwriteFile(t, src, dvsampleV1, 0o644)
	cfg := dvnewTestConfig(t, dir, "idem", false)
	cfg.SourcePath = src

	first, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	journalBytes, err := os.ReadFile(cfg.JournalPath)
	if err != nil {
		t.Fatal(err)
	}
	second, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatalf("rerun: %v", err)
	}
	if second.Appended != 0 || second.AlreadyConfirmed != 4 || second.Status != StateCompleted {
		t.Fatalf("rerun must only confirm: %+v", second)
	}
	again, err := os.ReadFile(cfg.JournalPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(again) != string(journalBytes) {
		t.Fatal("completed rerun rewrote the journal")
	}
	if first.BatchID != second.BatchID {
		t.Fatal("batch id changed on rerun")
	}
	dvassertJournalPositions(t, cfg.JournalPath, "legacy-v1", 4)
}

var dverrTestInterrupt = errors.New("test: simulated interruption")

func dvgenerateV1(n int) string {
	var b strings.Builder
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&b, `{"timestamp_ms":180000000%03d,"service":"svc-%d","unit":"u-%d","request":"req-%04d","latency_ms":%d.5,"status":200,"metric":"latency_ms"}`+"\n", i%1000, i%3, i%5, i, i%50)
	}
	return b.String()
}

func TestInterruptResumeContinuesFromConfirmedPosition(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "big.jsonl")
	content := dvgenerateV1(20)
	dvwriteFile(t, src, content, 0o644)
	cfg := dvnewTestConfig(t, dir, "resume", false)
	cfg.SourcePath = src

	var hookCalls atomic.Int32
	cfg.Hooks.BeforeRecord = func(seq uint64, _ observe.V1Record) error {
		hookCalls.Add(1)
		if seq == 3 {
			return dverrTestInterrupt
		}
		return nil
	}
	if _, err := Run(context.Background(), cfg); !errors.Is(err, dverrTestInterrupt) {
		t.Fatalf("expected interrupt, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(cfg.StateDir, WatermarkFileName)); !os.IsNotExist(err) {
		t.Fatal("watermark must not be published after interruption")
	}
	store, err := observe.Open(cfg.JournalPath)
	if err != nil {
		t.Fatal(err)
	}
	if store.Count() != 2 {
		t.Fatalf("confirmed prefix count=%d want 2", store.Count())
	}

	// Reopen with a clean hook: the engine must skip the two confirmed
	// positions and only invoke the hook for records 3..20.
	resumeCalls := atomic.Int32{}
	cfg.Hooks.BeforeRecord = func(seq uint64, _ observe.V1Record) error {
		resumeCalls.Add(1)
		if seq < 3 {
			t.Errorf("confirmed seq %d was reprocessed", seq)
		}
		return nil
	}
	res, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if res.Appended != 18 || res.AlreadyConfirmed != 2 {
		t.Fatalf("resume counts appended=%d confirmed=%d", res.Appended, res.AlreadyConfirmed)
	}
	if got := resumeCalls.Load(); got != 18 {
		t.Fatalf("hook calls on resume=%d want 18", got)
	}
	dvassertJournalPositions(t, cfg.JournalPath, "legacy-v1", 20)
	reopened, err := observe.Open(cfg.JournalPath)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.Count() != 20 || reopened.Generation() != 20 {
		t.Fatalf("final count=%d gen=%d", reopened.Count(), reopened.Generation())
	}
	report, err := LoadStatus(cfg.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	if report.Status != StateCompleted || report.Watermark.RecordsCommitted != 20 {
		t.Fatalf("final status: %+v", report)
	}
}

func TestTornTailIsRecoveredAndCompleteLineCorruptionIsFatal(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "in.jsonl")
	dvwriteFile(t, src, dvsampleV1, 0o644)
	cfg := dvnewTestConfig(t, dir, "torn", false)
	cfg.SourcePath = src
	cfg.Hooks.BeforeRecord = func(seq uint64, _ observe.V1Record) error {
		if seq == 3 {
			return dverrTestInterrupt
		}
		return nil
	}
	if _, err := Run(context.Background(), cfg); !errors.Is(err, dverrTestInterrupt) {
		t.Fatal(err)
	}
	// Simulate a kill during the third append: a partial envelope with no
	// closing JSON.
	f, err := os.OpenFile(cfg.JournalPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"version":2,"evidence":{"id":"v1-dead`); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Hooks = Hooks{}
	res, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatalf("resume after torn tail: %v", err)
	}
	if res.Appended != 2 || res.AlreadyConfirmed != 2 {
		t.Fatalf("counts after torn recovery: %+v", res)
	}
	dvassertJournalPositions(t, cfg.JournalPath, "legacy-v1", 4)

	// A complete but checksum-invalid final line is corruption, not a tear.
	bad := `{"version":2,"evidence":{"id":"x"},"checksum":"0000000000000000000000000000000000000000000000000000000000000000"}` + "\n"
	f, err = os.OpenFile(cfg.JournalPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(bad); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if _, err := Run(context.Background(), cfg); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("expected checksum mismatch error, got %v", err)
	}
}

func TestSourceDigestPinMismatchRejectsReopen(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "in.jsonl")
	dvwriteFile(t, src, dvsampleV1, 0o644)
	cfg := dvnewTestConfig(t, dir, "pin", false)
	cfg.SourcePath = src
	if _, err := Run(context.Background(), cfg); err != nil {
		t.Fatal(err)
	}
	// Mutate the frozen stock after the batch pinned it.
	dvwriteFile(t, src, dvsampleV1+"\n", 0o644)
	_, err := Run(context.Background(), cfg)
	var mismatch *PinMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("expected PinMismatchError, got %v", err)
	}
	if mismatch.Field != "source.sha256" {
		t.Fatalf("mismatch field=%s", mismatch.Field)
	}
}

func TestPolicyDigestPinnedAndStrictStatusChangesSuccess(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "status.jsonl")
	content := `{"timestamp_ms":1800000000000,"service":"svc","unit":"u","request":"r-302","latency_ms":1,"status":302,"metric":"latency_ms"}
{"timestamp_ms":1800000001000,"service":"svc","unit":"u","request":"r-404","latency_ms":2,"status":404,"metric":"latency_ms"}
{"timestamp_ms":1800000002000,"service":"svc","unit":"u","request":"r-503","latency_ms":3,"status":503,"metric":"latency_ms"}
`
	dvwriteFile(t, src, content, 0o644)

	legacy := dvnewTestConfig(t, dir, "legacy", false)
	legacy.SourcePath = src
	legacyRes, err := Run(context.Background(), legacy)
	if err != nil {
		t.Fatal(err)
	}
	legacyStore := dvassertJournalPositions(t, legacy.JournalPath, "legacy-v1", 3)

	strict := DefaultConfig(src, filepath.Join(dir, "strict.v2.jsonl"))
	strict.StateDir = filepath.Join(dir, "strict.state")
	strict.LockSourceAfterDone = false
	strict.Policy = DefaultPolicy()
	strict.Policy.StatusPolicy = observe.StatusPolicyStrict2xx
	strictRes, err := Run(context.Background(), strict)
	if err != nil {
		t.Fatal(err)
	}
	strictStore := dvassertJournalPositions(t, strict.JournalPath, "legacy-v1", 3)

	successByRequest := func(s *observe.Store) map[string]bool {
		out := map[string]bool{}
		for _, e := range s.Snapshot().Events {
			out[e.LogicalRequest] = e.Success
		}
		return out
	}
	ls, ss := successByRequest(legacyStore), successByRequest(strictStore)
	if !ls["r-302"] || !ls["r-404"] || ls["r-503"] {
		t.Fatalf("legacy status mapping wrong: %+v", ls)
	}
	if ss["r-302"] || ss["r-404"] || ss["r-503"] {
		t.Fatalf("strict 2xx mapping wrong: %+v", ss)
	}
	if legacyRes.Watermark.Journal.Digest == strictRes.Watermark.Journal.Digest {
		t.Fatal("different pinned policies must produce different ledger digests")
	}

	// Reopening the legacy batch with the strict policy is rejected.
	wrong := legacy
	wrong.Policy = strict.Policy
	_, err = Run(context.Background(), wrong)
	var pm *PolicyMismatchError
	if !errors.As(err, &pm) {
		t.Fatalf("expected PolicyMismatchError, got %v", err)
	}
}

func dvseedLiveWrite(t *testing.T, journal, logicalRequest string, eventTime int64) {
	t.Helper()
	store, err := observe.Open(journal)
	if err != nil {
		t.Fatal(err)
	}
	e := model.Evidence{
		ID: "live-" + logicalRequest, Source: "live-api", Sequence: 1,
		ObservedAt: eventTime, EventTime: eventTime, Kind: model.RequestEvidence,
		ServiceID: "checkout", UnitID: "checkout-z0-0", LogicalRequest: logicalRequest,
		Attempt: 1, Metric: "latency_ms", Value: 99.9, Success: true,
		Attributes: map[string]string{"writer": "v2-live"},
	}
	if _, err := store.Append(e); err != nil {
		t.Fatal(err)
	}
}
