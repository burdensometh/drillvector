package observe

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"drillvector/internal/model"
)

type conflictError struct {
	Source   string
	Sequence uint64
}

func (e conflictError) Error() string {
	return fmt.Sprintf("source %s sequence %d conflicts with existing evidence", e.Source, e.Sequence)
}

type Receipt struct {
	ID         string `json:"id"`
	Source     string `json:"source"`
	Sequence   uint64 `json:"sequence"`
	Generation int64  `json:"generation"`
	Digest     string `json:"digest"`
	Duplicate  bool   `json:"duplicate"`
}

type position struct {
	ID, Digest string
	Generation int64
}

type Store struct {
	mu         sync.RWMutex
	events     []model.Evidence
	byID       map[string]int
	positions  map[string]position
	generation int64
	path       string
}

func NewMemory() *Store { return &Store{byID: map[string]int{}, positions: map[string]position{}} }

func Open(path string) (*Store, error) {
	s := NewMemory()
	s.path = path
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	scan := bufio.NewScanner(f)
	buf := make([]byte, 0, 64*1024)
	scan.Buffer(buf, 4*1024*1024)
	line := 0
	for scan.Scan() {
		line++
		raw := bytes.TrimSpace(scan.Bytes())
		if len(raw) == 0 {
			continue
		}
		var env envelope
		if err := json.Unmarshal(raw, &env); err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		if env.Version != 2 {
			return nil, fmt.Errorf("line %d: unsupported version %d", line, env.Version)
		}
		if err := verifyEnvelope(env); err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		if _, _, err := s.appendLocked(env.Evidence, false, ""); err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
	}
	if err := scan.Err(); err != nil {
		return nil, err
	}
	return s, nil
}

type envelope struct {
	Version  int            `json:"version"`
	Evidence model.Evidence `json:"evidence"`
	Checksum string         `json:"checksum"`
}

func evidenceDigest(e model.Evidence) (string, error) {
	copy := e
	if copy.Attributes == nil {
		copy.Attributes = map[string]string{}
	}
	return model.CanonicalDigest(copy)
}
func makeEnvelope(e model.Evidence) (envelope, error) {
	d, err := evidenceDigest(e)
	return envelope{Version: 2, Evidence: e, Checksum: d}, err
}
func verifyEnvelope(e envelope) error {
	d, err := evidenceDigest(e.Evidence)
	if err != nil {
		return err
	}
	if d != e.Checksum {
		return errors.New("evidence checksum mismatch")
	}
	return nil
}

func positionKey(source string, seq uint64) string {
	return source + "\x00" + strconv.FormatUint(seq, 10)
}

func (s *Store) Append(e model.Evidence) (Receipt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, _, err := s.appendLocked(e, true, "")
	return r, err
}

// AppendBackfill appends a v1 backfill record under the same sealed-ledger
// rules as Append, while resolving collisions with live v2 writes that share
// the same LogicalRequest but occupy a different source position namespace.
//
//   - LogicalConflictMerge appends the backfill at its own (source,sequence)
//     position and returns the ordered logical-request sibling set.
//   - LogicalConflictReject writes nothing and returns *LogicalConflictError
//     carrying the overlapping evidence.
//
// The logical check and the append happen under the store write lock, so an
// in-process concurrent writer cannot slip between detection and persistence.
func (s *Store) AppendBackfill(e model.Evidence, logicalPolicy string) (Receipt, []model.Evidence, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendLocked(e, true, logicalPolicy)
}

func (s *Store) appendLocked(e model.Evidence, persist bool, logicalPolicy string) (Receipt, []model.Evidence, error) {
	if err := model.ValidateEvidence(e); err != nil {
		return Receipt{}, nil, err
	}
	d, err := evidenceDigest(e)
	if err != nil {
		return Receipt{}, nil, err
	}
	key := positionKey(e.Source, e.Sequence)
	if p, ok := s.positions[key]; ok {
		if p.Digest != d {
			return Receipt{}, nil, conflictError{e.Source, e.Sequence}
		}
		return Receipt{ID: p.ID, Source: e.Source, Sequence: e.Sequence, Generation: p.Generation, Digest: p.Digest, Duplicate: true}, nil, nil
	}
	if idx, ok := s.byID[e.ID]; ok {
		priorD, _ := evidenceDigest(s.events[idx])
		if priorD != d {
			return Receipt{}, nil, fmt.Errorf("evidence id %s conflicts", e.ID)
		}
		p := s.positions[positionKey(s.events[idx].Source, s.events[idx].Sequence)]
		return Receipt{ID: e.ID, Source: e.Source, Sequence: e.Sequence, Generation: p.Generation, Digest: d, Duplicate: true}, nil, nil
	}
	var logicalMembers []model.Evidence
	if e.LogicalRequest != "" && logicalPolicy != "" {
		switch logicalPolicy {
		case LogicalConflictMerge, LogicalConflictReject:
		default:
			return Receipt{}, nil, fmt.Errorf("unknown logical conflict policy %q", logicalPolicy)
		}
		for _, ex := range s.events {
			if ex.LogicalRequest == e.LogicalRequest && ex.Source != e.Source {
				logicalMembers = append(logicalMembers, ex)
			}
		}
		if len(logicalMembers) > 0 && logicalPolicy == LogicalConflictReject {
			return Receipt{}, nil, &LogicalConflictError{
				LogicalRequest: e.LogicalRequest,
				Incoming:       e,
				Existing:       append([]model.Evidence(nil), logicalMembers...),
			}
		}
	}
	if persist && s.path != "" {
		if err := appendFile(s.path, e); err != nil {
			return Receipt{}, nil, err
		}
	}
	s.generation++
	s.events = append(s.events, e)
	s.byID[e.ID] = len(s.events) - 1
	s.positions[key] = position{e.ID, d, s.generation}
	return Receipt{ID: e.ID, Source: e.Source, Sequence: e.Sequence, Generation: s.generation, Digest: d}, append(logicalMembers, e), nil
}

// PositionReceipt returns the sealed receipt for a (source,sequence) position,
// used by resuming migrations to identify the confirmed prefix without
// re-appending confirmed evidence.
func (s *Store) PositionReceipt(source string, sequence uint64) (Receipt, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	p, ok := s.positions[positionKey(source, sequence)]
	if !ok {
		return Receipt{}, false
	}
	return Receipt{ID: p.ID, Source: source, Sequence: sequence, Generation: p.Generation, Digest: p.Digest}, true
}

func appendFile(path string, e model.Evidence) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	env, err := makeEnvelope(e)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err = f.Write(append(raw, '\n')); err != nil {
		return err
	}
	return f.Sync()
}

func (s *Store) Snapshot() model.EvidenceSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	events := append([]model.Evidence(nil), s.events...)
	sortEvidence(events)
	d, _ := model.CanonicalDigest(events)
	return model.EvidenceSnapshot{Generation: s.generation, Digest: d, Count: len(events), Events: events}
}

func (s *Store) SnapshotAt(generation int64) (model.EvidenceSnapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if generation < 0 || generation > s.generation {
		return model.EvidenceSnapshot{}, fmt.Errorf("generation %d unavailable", generation)
	}
	events := append([]model.Evidence(nil), s.events[:generation]...)
	sortEvidence(events)
	d, _ := model.CanonicalDigest(events)
	return model.EvidenceSnapshot{Generation: generation, Digest: d, Count: len(events), Events: events}, nil
}

func sortEvidence(events []model.Evidence) {
	sort.SliceStable(events, func(i, j int) bool {
		if events[i].EventTime != events[j].EventTime {
			return events[i].EventTime < events[j].EventTime
		}
		if events[i].ObservedAt != events[j].ObservedAt {
			return events[i].ObservedAt < events[j].ObservedAt
		}
		if events[i].Source != events[j].Source {
			return events[i].Source < events[j].Source
		}
		return events[i].Sequence < events[j].Sequence
	})
}

func (s *Store) Generation() int64 { s.mu.RLock(); defer s.mu.RUnlock(); return s.generation }
func (s *Store) Count() int        { s.mu.RLock(); defer s.mu.RUnlock(); return len(s.events) }

// Path returns the durable journal path the store appends to ("" for memory).
func (s *Store) Path() string { s.mu.RLock(); defer s.mu.RUnlock(); return s.path }

func (s *Store) ByWindow(w model.Window) []model.Evidence {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []model.Evidence
	for _, e := range s.events {
		if w.Contains(e.EventTime) {
			out = append(out, e)
		}
	}
	sortEvidence(out)
	return out
}

func (s *Store) ByLogicalRequest(id string) []model.Evidence {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []model.Evidence
	for _, e := range s.events {
		if e.LogicalRequest == id {
			out = append(out, e)
		}
	}
	sortEvidence(out)
	return out
}

func (s *Store) Verify() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.events) != len(s.byID) || len(s.events) != len(s.positions) {
		return errors.New("store indexes disagree")
	}
	for i, e := range s.events {
		if s.byID[e.ID] != i {
			return fmt.Errorf("id index mismatch for %s", e.ID)
		}
		d, _ := evidenceDigest(e)
		p, ok := s.positions[positionKey(e.Source, e.Sequence)]
		if !ok || p.Digest != d {
			return fmt.Errorf("position index mismatch for %s", e.ID)
		}
	}
	return nil
}

// ImportV1 accepts the frozen legacy shape. v1 used timestamp_ms, latency_ms,
// status and a string request id; it did not have explicit attempts. The
// deterministic translation is shared with the batch migration engine so a
// one-shot import and a resumed batch produce byte-identical evidence.
func (s *Store) ImportV1(r io.Reader, source string) (int, error) {
	return ScanV1(r, func(seq uint64, _ []byte, v V1Record) error {
		_, err := s.Append(MapV1Evidence(v, source, seq))
		return err
	})
}

func ExportV1(w io.Writer, events []model.Evidence) error {
	enc := json.NewEncoder(w)
	for _, e := range events {
		if e.Kind != model.RequestEvidence {
			continue
		}
		status := 200
		if !e.Success {
			status = 503
		}
		// Migrated v1 rows carry the original numeric status as an attribute;
		// preserve it so the old read entry stays faithful during transition.
		if raw, ok := e.Attributes["status"]; ok {
			if n, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil && n > 0 {
				status = n
			}
		}
		v := struct {
			TimestampMS int64   `json:"timestamp_ms"`
			Service     string  `json:"service"`
			Unit        string  `json:"unit"`
			Request     string  `json:"request"`
			LatencyMS   float64 `json:"latency_ms"`
			Status      int     `json:"status"`
			Metric      string  `json:"metric"`
		}{e.EventTime / 1_000_000, e.ServiceID, e.UnitID, e.LogicalRequest, e.Value, status, e.Metric}
		if err := enc.Encode(v); err != nil {
			return err
		}
	}
	return nil
}
