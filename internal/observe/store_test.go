package observe

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"drillvector/internal/model"
)

func evidence(id string, seq uint64) value { return value{id, seq} }

type value struct {
	id  string
	seq uint64
}

func (v value) event() model.Evidence {
	return model.Evidence{ID: v.id, Source: "s", Sequence: v.seq, ObservedAt: int64(v.seq), EventTime: int64(v.seq), Kind: model.RequestEvidence, ServiceID: "svc", UnitID: "u", LogicalRequest: v.id, Attempt: 1, Metric: "latency_ms", Value: 1, Success: true}
}

func TestAppendDuplicateAndConflict(t *testing.T) {
	s := NewMemory()
	e := evidence("a", 1).event()
	r, err := s.Append(e)
	if err != nil || r.Duplicate {
		t.Fatalf("first: %#v %v", r, err)
	}
	r, err = s.Append(e)
	if err != nil || !r.Duplicate {
		t.Fatalf("duplicate: %#v %v", r, err)
	}
	e.Value = 2
	if _, err = s.Append(e); err == nil {
		t.Fatal("expected conflict")
	}
	if s.Generation() != 1 {
		t.Fatalf("generation=%d", s.Generation())
	}
}
func TestPersistAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "evidence.jsonl")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err = s.Append(evidence(string(rune('a'+i)), uint64(i)).event()); err != nil {
			t.Fatal(err)
		}
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.Count() != 3 || reopened.Generation() != 3 {
		t.Fatalf("count=%d generation=%d", reopened.Count(), reopened.Generation())
	}
	if err := reopened.Verify(); err != nil {
		t.Fatal(err)
	}
}
func TestLegacyImport(t *testing.T) {
	s := NewMemory()
	n, err := s.ImportV1(strings.NewReader(`{"timestamp_ms":10,"service":"svc","unit":"u","request":"r","latency_ms":2,"status":200}`+"\n"), "old")
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 || s.Count() != 1 {
		t.Fatalf("imported=%d count=%d", n, s.Count())
	}
	snap := s.Snapshot()
	if snap.Events[0].Attributes["legacy"] != "v1" {
		t.Fatal("legacy marker missing")
	}
}
func TestChecksumRejectsTampering(t *testing.T) {
	path := filepath.Join(t.TempDir(), "evidence.jsonl")
	s, _ := Open(path)
	s.Append(evidence("a", 1).event())
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-3] = 'x'
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path); err == nil {
		t.Fatal("expected checksum or JSON failure")
	}
}
