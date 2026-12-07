package observe

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"

	"drillvector/internal/model"
)

// Frozen v1 status policies. A migration batch pins the policy it used so a
// resumed batch can never silently reinterpret the same legacy bytes.
const (
	// StatusPolicyLegacy is the original one-shot import rule: the raw numeric
	// status is retained in attributes["status"] and Success is true for the
	// 2xx..4xx range [200,500).
	StatusPolicyLegacy = "legacy-200-499-attribute"
	// StatusPolicyStrict2xx keeps the raw status attribute but derives
	// Success only from [200,300).
	StatusPolicyStrict2xx = "strict-2xx-attribute"
)

// V1Record is the frozen v1 JSONL stock shape. It is the exact contract of
// samples/checkout-v1.jsonl and of any legacy reader during transition.
type V1Record struct {
	TimestampMS int64   `json:"timestamp_ms"`
	Service     string  `json:"service"`
	Unit        string  `json:"unit"`
	Request     string  `json:"request"`
	LatencyMS   float64 `json:"latency_ms"`
	Status      int     `json:"status"`
	Metric      string  `json:"metric"`
}

// ParseV1Line decodes one non-empty v1 JSON line.
func ParseV1Line(raw []byte) (V1Record, error) {
	var v V1Record
	if err := json.Unmarshal(raw, &v); err != nil {
		return V1Record{}, err
	}
	return v, nil
}

// MapV1Evidence is the deterministic v1 -> v2 translation used by the legacy
// one-shot importer. It must stay byte-for-byte identical to the original
// ImportV1 mapping so existing journals and resumed batches share digests.
func MapV1Evidence(v V1Record, source string, seq uint64) model.Evidence {
	return MapV1EvidenceStatus(v, source, seq, StatusPolicyLegacy)
}

// MapV1EvidenceStatus applies a pinned status policy. seq is the 1-based
// ordinal of the non-empty record within the source file; empty physical
// lines do not consume a sequence number.
func MapV1EvidenceStatus(v V1Record, source string, seq uint64, statusPolicy string) model.Evidence {
	metric := v.Metric
	if metric == "" {
		metric = "latency_ms"
	}
	success := v.Status >= 200 && v.Status < 500
	switch statusPolicy {
	case "", StatusPolicyLegacy:
		success = v.Status >= 200 && v.Status < 500
	case StatusPolicyStrict2xx:
		success = v.Status >= 200 && v.Status < 300
	default:
		// Validation happens at the migration boundary; keep the legacy rule
		// as a safe fallback for direct callers.
		success = v.Status >= 200 && v.Status < 500
	}
	idRaw := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d\x00%s", source, seq, v.Request)))
	return model.Evidence{
		ID:             "v1-" + hex.EncodeToString(idRaw[:8]),
		Source:         source,
		Sequence:       seq,
		ObservedAt:     v.TimestampMS * 1_000_000,
		EventTime:      v.TimestampMS * 1_000_000,
		Kind:           model.RequestEvidence,
		ServiceID:      v.Service,
		UnitID:         v.Unit,
		LogicalRequest: v.Request,
		Attempt:        1,
		Metric:         metric,
		Value:          v.LatencyMS,
		Success:        success,
		Attributes: map[string]string{
			"legacy": "v1",
			"status": fmt.Sprintf("%d", v.Status),
		},
	}
}

// ScanV1 streams the non-empty records of a v1 JSONL stream. The callback
// receives the 1-based record sequence (blank lines skipped) and a copy of the
// trimmed raw line. It returns the number of records visited.
func ScanV1(r io.Reader, fn func(seq uint64, raw []byte, rec V1Record) error) (int, error) {
	scan := bufio.NewScanner(r)
	buf := make([]byte, 0, 64*1024)
	scan.Buffer(buf, 4*1024*1024)
	count := 0
	var seq uint64
	for scan.Scan() {
		raw := bytes.TrimSpace(scan.Bytes())
		if len(raw) == 0 {
			continue
		}
		rec, err := ParseV1Line(raw)
		if err != nil {
			return count, fmt.Errorf("v1 line %d: %w", count+1, err)
		}
		seq++
		count++
		if fn != nil {
			if err := fn(seq, append([]byte(nil), raw...), rec); err != nil {
				return count, err
			}
		}
	}
	if err := scan.Err(); err != nil {
		return count, err
	}
	return count, nil
}
