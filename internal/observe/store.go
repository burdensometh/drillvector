package observe

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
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
		if _, err := s.appendLocked(env.Evidence, false); err != nil {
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
	return s.appendLocked(e, true)
}

func (s *Store) appendLocked(e model.Evidence, persist bool) (Receipt, error) {
	if err := model.ValidateEvidence(e); err != nil {
		return Receipt{}, err
	}
	d, err := evidenceDigest(e)
	if err != nil {
		return Receipt{}, err
	}
	key := positionKey(e.Source, e.Sequence)
	if p, ok := s.positions[key]; ok {
		if p.Digest != d {
			return Receipt{}, conflictError{e.Source, e.Sequence}
		}
		return Receipt{ID: p.ID, Source: e.Source, Sequence: e.Sequence, Generation: p.Generation, Digest: p.Digest, Duplicate: true}, nil
	}
	if idx, ok := s.byID[e.ID]; ok {
		priorD, _ := evidenceDigest(s.events[idx])
		if priorD != d {
			return Receipt{}, fmt.Errorf("evidence id %s conflicts", e.ID)
		}
		p := s.positions[positionKey(s.events[idx].Source, s.events[idx].Sequence)]
		return Receipt{ID: e.ID, Source: e.Source, Sequence: e.Sequence, Generation: p.Generation, Digest: d, Duplicate: true}, nil
	}
	if persist && s.path != "" {
		if err := appendFile(s.path, e); err != nil {
			return Receipt{}, err
		}
	}
	s.generation++
	s.events = append(s.events, e)
	s.byID[e.ID] = len(s.events) - 1
	s.positions[key] = position{e.ID, d, s.generation}
	return Receipt{ID: e.ID, Source: e.Source, Sequence: e.Sequence, Generation: s.generation, Digest: d}, nil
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

// Get returns the evidence row with the given ID.
func (s *Store) Get(id string) (model.Evidence, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	i, ok := s.byID[id]
	if !ok {
		return model.Evidence{}, false
	}
	return s.events[i], true
}

// Watermark returns the highest Sequence committed for a source.
func (s *Store) Watermark(source string) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var wm uint64
	for _, e := range s.events {
		if e.Source == source && e.Sequence > wm {
			wm = e.Sequence
		}
	}
	return wm
}

// Watermarks returns the highest Sequence for every source.
func (s *Store) Watermarks() map[string]uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := map[string]uint64{}
	for _, e := range s.events {
		if e.Sequence > out[e.Source] {
			out[e.Source] = e.Sequence
		}
	}
	return out
}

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
// status and a string request id; it did not have explicit attempts.
func (s *Store) ImportV1(r io.Reader, source string) (int, error) {
	type old struct {
		TimestampMS int64   `json:"timestamp_ms"`
		Service     string  `json:"service"`
		Unit        string  `json:"unit"`
		Request     string  `json:"request"`
		LatencyMS   float64 `json:"latency_ms"`
		Status      int     `json:"status"`
		Metric      string  `json:"metric"`
	}
	scan := bufio.NewScanner(r)
	count := 0
	seq := uint64(0)
	for scan.Scan() {
		raw := strings.TrimSpace(scan.Text())
		if raw == "" {
			continue
		}
		var v old
		if err := json.Unmarshal([]byte(raw), &v); err != nil {
			return count, fmt.Errorf("v1 line %d: %w", count+1, err)
		}
		seq++
		metric := v.Metric
		if metric == "" {
			metric = "latency_ms"
		}
		idRaw := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d\x00%s", source, seq, v.Request)))
		e := model.Evidence{ID: "v1-" + hex.EncodeToString(idRaw[:8]), Source: source, Sequence: seq, ObservedAt: v.TimestampMS * 1_000_000, EventTime: v.TimestampMS * 1_000_000, Kind: model.RequestEvidence, ServiceID: v.Service, UnitID: v.Unit, LogicalRequest: v.Request, Attempt: 1, Metric: metric, Value: v.LatencyMS, Success: v.Status >= 200 && v.Status < 500, Attributes: map[string]string{"legacy": "v1", "status": strconv.Itoa(v.Status)}}
		if _, err := s.Append(e); err != nil {
			return count, err
		}
		count++
	}
	if err := scan.Err(); err != nil {
		return count, err
	}
	return count, nil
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
