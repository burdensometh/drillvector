package observe

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"drillvector/internal/model"
)

func dvbackfillEvidence(id string, seq uint64, logical string, value float64) model.Evidence {
	return model.Evidence{
		ID: id, Source: "legacy-v1", Sequence: seq, ObservedAt: int64(seq) * 1000, EventTime: int64(seq) * 1000,
		Kind: model.RequestEvidence, ServiceID: "svc", UnitID: "u", LogicalRequest: logical, Attempt: 1,
		Metric: "latency_ms", Value: value, Success: true, Attributes: map[string]string{"legacy": "v1"},
	}
}

func dvliveEvidence(id string, seq uint64, logical string) model.Evidence {
	return model.Evidence{
		ID: id, Source: "live-api", Sequence: seq, ObservedAt: 1, EventTime: 1,
		Kind: model.RequestEvidence, ServiceID: "svc", UnitID: "u", LogicalRequest: logical, Attempt: 1,
		Metric: "latency_ms", Value: 1, Success: true,
	}
}

func TestAppendBackfillMergeReturnsSiblings(t *testing.T) {
	s := NewMemory()
	if _, _, err := s.AppendBackfill(dvliveEvidence("live-1", 1, "req-shared"), LogicalConflictMerge); err != nil {
		t.Fatal(err)
	}
	r, members, err := s.AppendBackfill(dvbackfillEvidence("v1-1", 1, "req-shared", 2), LogicalConflictMerge)
	if err != nil {
		t.Fatal(err)
	}
	if r.Duplicate || r.ID != "v1-1" {
		t.Fatalf("receipt=%+v", r)
	}
	if len(members) != 2 {
		t.Fatalf("members=%d want 2", len(members))
	}
	if s.Count() != 2 {
		t.Fatalf("count=%d", s.Count())
	}
	if err := s.Verify(); err != nil {
		t.Fatal(err)
	}
}

func TestAppendBackfillRejectWritesNothing(t *testing.T) {
	s := NewMemory()
	if _, _, err := s.AppendBackfill(dvliveEvidence("live-1", 1, "req-shared"), LogicalConflictReject); err != nil {
		t.Fatal(err)
	}
	_, _, err := s.AppendBackfill(dvbackfillEvidence("v1-1", 1, "req-shared", 2), LogicalConflictReject)
	var lce *LogicalConflictError
	if !errors.As(err, &lce) {
		t.Fatalf("expected LogicalConflictError, got %v", err)
	}
	if lce.LogicalRequest != "req-shared" || len(lce.Existing) != 1 {
		t.Fatalf("conflict=%+v", lce)
	}
	if s.Count() != 1 {
		t.Fatalf("rejected backfill must not be stored, count=%d", s.Count())
	}
	// Unknown policy is a validation error.
	if _, _, err := s.AppendBackfill(dvbackfillEvidence("v1-2", 2, "other", 3), "bogus"); err == nil {
		t.Fatal("expected unknown policy error")
	}
}

func TestPositionReceipt(t *testing.T) {
	s := NewMemory()
	if _, ok := s.PositionReceipt("src", 7); ok {
		t.Fatal("missing position should report false")
	}
	e := dvbackfillEvidence("a", 7, "r", 1)
	if _, err := s.Append(e); err != nil {
		t.Fatal(err)
	}
	r, ok := s.PositionReceipt(e.Source, e.Sequence)
	if !ok || r.ID != e.ID || r.Digest == "" {
		t.Fatalf("position receipt=%+v ok=%v", r, ok)
	}
}

func TestOpenRecoverTailTruncatesTornFinalLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.jsonl")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := uint64(1); i <= 2; i++ {
		if _, err := s.Append(dvbackfillEvidence("e"+string(rune('0'+i)), i, "r", float64(i))); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(string(raw), "}\n") {
		t.Fatal("setup: expected newline-terminated journal")
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"version":2,"evidence":{"id":"torn"`); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := OpenRecoverTail(path)
	if err != nil {
		t.Fatalf("OpenRecoverTail: %v", err)
	}
	if recovered.Count() != 2 {
		t.Fatalf("recovered count=%d want 2", recovered.Count())
	}
	// The truncated tail is gone and the file still verifies strictly.
	strict, err := Open(path)
	if err != nil {
		t.Fatalf("strict open after recovery: %v", err)
	}
	if strict.Count() != 2 || strict.Verify() != nil {
		t.Fatalf("strict journal invalid: count=%d verify=%v", strict.Count(), strict.Verify())
	}
}

func TestOpenRecoverTailKeepsChecksumCorruptionFatal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal.jsonl")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(dvbackfillEvidence("a", 1, "r", 1)); err != nil {
		t.Fatal(err)
	}
	bad := `{"version":2,"evidence":{},"checksum":"` + strings.Repeat("0", 64) + `"}` + "\n"
	if err := os.WriteFile(path, append(dvmustRead(t, path), []byte(bad)...), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRecoverTail(path); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("expected checksum mismatch, got %v", err)
	}
}

func dvmustRead(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
