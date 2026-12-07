// Package waves implements immutable, event-sourced rollout waves for the
// DrillVector experiment engine.
//
// A wave is one step of a gradual perturbation rollout across the processing
// units of a single service. The wave log is append-only: every declaration,
// start, completion and abort is recorded as an immutable Fact with a content
// digest and a source position (source, sequence). Attribution for a wave is
// computed from a pinned fact snapshot and a pinned evidence generation, so
// late-arriving records can only produce a new report; earlier reports stay
// reproducible byte-for-byte.
//
// Cohort rules enforced by the analyzer:
//
//   - The units actually executed by a wave are that wave's treatment arm.
//   - Units that never entered the wave (including units reserved for later
//     waves and units a partial abort never reached) remain control candidates.
//   - A unit already executed by an earlier wave is permanently excluded from
//     every later wave's unperturbed sample.
//   - Records observed while any wave perturbation is active on a candidate
//     unit are excluded from the unperturbed sample.
//   - An aborted wave keeps its executed facts: the executed subset is analyzed
//     against the preserved actual start/abort boundary.
package waves

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"drillvector/internal/model"
)

// Status is the resolved lifecycle state of a wave.
type Status string

const (
	// StatusDeclared means only a declaration fact exists (no execution evidence).
	StatusDeclared Status = "declared"
	// StatusStarted means the wave has an actual start but no terminal fact.
	StatusStarted Status = "started"
	// StatusCompleted means a wave-ended fact terminated the rollout normally.
	StatusCompleted Status = "completed"
	// StatusAborted means a wave-aborted fact terminated the rollout early.
	StatusAborted Status = "aborted"
)

// FactType enumerates the immutable wave fact kinds.
type FactType string

const (
	FactDeclared    FactType = "wave_declared"
	FactStarted     FactType = "wave_started"
	FactUnitStarted FactType = "unit_started"
	FactEnded       FactType = "wave_ended"
	FactAborted     FactType = "wave_aborted"
)

// Fact is an immutable wave fact. Identity is the source position
// (Source, Sequence); the digest binds the full content. A retry that repeats
// a position with identical content returns the first receipt; a conflicting
// content at an occupied position is rejected.
type Fact struct {
	ID             string                 `json:"id"`
	Source         string                 `json:"source"`
	Sequence       uint64                 `json:"sequence"`
	Type           FactType               `json:"type"`
	WaveID         string                 `json:"wave_id"`
	Index          int                    `json:"index,omitempty"`
	ServiceID      string                 `json:"service_id"`
	PerturbationID string                 `json:"perturbation_id,omitempty"`
	Kind           model.PerturbationKind `json:"kind,omitempty"`
	Magnitude      float64                `json:"magnitude,omitempty"`
	// EventTime is the nanosecond instant the fact refers to: the declared
	// planned time for declarations, the actual start for start facts, the
	// terminal instant for end/abort facts, or the unit activation instant.
	EventTime int64 `json:"event_time"`
	// RecordedAt is when the fact was ingested (the arrival timestamp).
	RecordedAt int64 `json:"recorded_at,omitempty"`
	// UnitID scopes a unit_started fact to one processing unit.
	UnitID string `json:"unit_id,omitempty"`
	// Units carries the declared enrollment for declared facts, or the set of
	// units an operator confirms were executed by a start/terminal fact.
	Units []string `json:"units,omitempty"`
	// PlannedStart/PlannedEnd preserve the original rollout plan.
	PlannedStart int64 `json:"planned_start,omitempty"`
	PlannedEnd   int64 `json:"planned_end,omitempty"`
	// Reason records an abort or anomaly explanation.
	Reason string `json:"reason,omitempty"`
	// EvidenceIDs anchor the fact to records in the checksummed evidence journal.
	EvidenceIDs []string          `json:"evidence_ids,omitempty"`
	Attributes  map[string]string `json:"attributes,omitempty"`
}

// Receipt is the acknowledgment returned by an append.
type Receipt struct {
	ID         string `json:"id"`
	Source     string `json:"source"`
	Sequence   uint64 `json:"sequence"`
	Generation int64  `json:"generation"`
	Digest     string `json:"digest"`
	Duplicate  bool   `json:"duplicate"`
}

// BookSnapshot is an immutable, generation-pinned view of the fact log.
type BookSnapshot struct {
	Generation int64  `json:"generation"`
	Digest     string `json:"digest"`
	Count      int    `json:"count"`
	Facts      []Fact `json:"facts"`
}

// Anchor points at the immutable record that proves a wave boundary.
type Anchor struct {
	Kind   string `json:"kind"` // wave_fact | activation_evidence | terminal_evidence
	ID     string `json:"id"`
	At     int64  `json:"at"`
	UnitID string `json:"unit_id,omitempty"`
	Basis  string `json:"basis"`
}

// Wave is the resolved, evidence-anchored timeline of one wave.
type Wave struct {
	ID             string                 `json:"id"`
	Index          int                    `json:"index"`
	ServiceID      string                 `json:"service_id"`
	PerturbationID string                 `json:"perturbation_id"`
	Kind           model.PerturbationKind `json:"kind"`
	Magnitude      float64                `json:"magnitude"`
	Status         Status                 `json:"status"`

	PlannedStart int64 `json:"planned_start"`
	PlannedEnd   int64 `json:"planned_end"`

	// ActualStart is the evidenced/confirmed first activation instant.
	ActualStart int64 `json:"actual_start"`
	// ActualEnd is the terminal instant (end or abort); zero while ongoing.
	ActualEnd int64 `json:"actual_end"`

	StartBasis   string   `json:"start_basis,omitempty"`
	EndBasis     string   `json:"end_basis,omitempty"`
	StartAnchors []Anchor `json:"start_anchors"`
	EndAnchors   []Anchor `json:"end_anchors"`

	DeclaredUnits    []string `json:"declared_units"`
	ExecutedUnits    []string `json:"executed_units"`
	NotExecutedUnits []string `json:"not_executed_units"`

	AbortReason string `json:"abort_reason,omitempty"`

	// Facts is the complete immutable fact chain for this wave, ordered by
	// append-independent canonical order so recomputation is stable.
	Facts []Fact `json:"facts"`

	// EvidenceIDs is the sorted set of journal evidence ids linked to the
	// wave by perturbation id or by fact anchors.
	EvidenceIDs []string `json:"evidence_ids,omitempty"`
}

// ExposureSpan returns the half-open interval during which the wave
// perturbation is active on its executed units. An ongoing wave ends at the
// caller-supplied horizon; zero horizon means an open-ended span.
func (w Wave) ExposureSpan(horizon int64) model.Window {
	end := w.ActualEnd
	if end <= w.ActualStart {
		if horizon > w.ActualStart {
			end = horizon
		} else {
			end = w.ActualStart + 1
		}
	}
	return model.Window{Start: w.ActualStart, End: end}
}

// Spec is a declarative description of a wave used to build an immutable fact
// book without manually appending every lifecycle fact.
type Spec struct {
	ID             string                 `json:"id"`
	Index          int                    `json:"index"`
	ServiceID      string                 `json:"service_id"`
	PerturbationID string                 `json:"perturbation_id"`
	Kind           model.PerturbationKind `json:"kind"`
	Magnitude      float64                `json:"magnitude"`
	// Units is the full declared enrollment.
	Units []string `json:"units"`
	// ExecutedUnits overrides the executed set recorded on the terminal fact
	// (used for a partial abort). Defaults to Units.
	ExecutedUnits []string `json:"executed_units,omitempty"`
	PlannedStart  int64    `json:"planned_start"`
	PlannedEnd    int64    `json:"planned_end"`
	// ActualStart > 0 emits a wave_started fact at this instant.
	ActualStart int64 `json:"actual_start"`
	// ActualEnd > 0 emits a terminal fact: wave_aborted when Aborted,
	// otherwise wave_ended, at this instant.
	ActualEnd int64  `json:"actual_end"`
	Aborted   bool   `json:"aborted"`
	Reason    string `json:"reason,omitempty"`
	// Source is the fact source identity; defaults to "wave-controller".
	Source string `json:"source,omitempty"`
}

// Validate checks a fact's structural completeness.
func ValidateFact(f Fact) error {
	if strings.TrimSpace(f.ID) == "" {
		return errors.New("wave fact id is required")
	}
	if strings.TrimSpace(f.Source) == "" {
		return errors.New("wave fact source is required")
	}
	if f.Sequence == 0 {
		return fmt.Errorf("wave fact %s has zero sequence", f.ID)
	}
	if strings.TrimSpace(f.WaveID) == "" {
		return fmt.Errorf("wave fact %s has no wave id", f.ID)
	}
	if strings.TrimSpace(f.ServiceID) == "" {
		return fmt.Errorf("wave fact %s has no service id", f.ID)
	}
	if f.EventTime <= 0 {
		return fmt.Errorf("wave fact %s has invalid event time", f.ID)
	}
	if math.IsNaN(f.Magnitude) || math.IsInf(f.Magnitude, 0) || f.Magnitude < 0 {
		return fmt.Errorf("wave fact %s has invalid magnitude", f.ID)
	}
	switch f.Type {
	case FactDeclared, FactStarted, FactUnitStarted, FactEnded, FactAborted:
	default:
		return fmt.Errorf("wave fact %s has unknown type %q", f.ID, f.Type)
	}
	if f.Type == FactDeclared && len(f.Units) == 0 {
		return fmt.Errorf("declared wave fact %s must name units", f.ID)
	}
	if f.Type == FactUnitStarted && f.UnitID == "" {
		return fmt.Errorf("unit_started fact %s must name a unit", f.ID)
	}
	if f.Kind != "" {
		switch f.Kind {
		case model.Latency, model.ErrorRate, model.Unavailable:
		default:
			return fmt.Errorf("wave fact %s has unknown perturbation kind %q", f.ID, f.Kind)
		}
	}
	return nil
}

func factDigest(f Fact) (string, error) {
	copy := f
	if copy.Attributes == nil {
		copy.Attributes = map[string]string{}
	}
	return model.CanonicalDigest(copy)
}

func sortedStrings(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}

// sortFacts returns a canonically ordered copy of facts. Ordering is by event
// time, then recorded time, wave id, fact type and source position so that
// recomputation over the same set is stable regardless of append order.
func sortFacts(in []Fact) []Fact {
	out := append([]Fact(nil), in...)
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.EventTime != b.EventTime {
			return a.EventTime < b.EventTime
		}
		if a.RecordedAt != b.RecordedAt {
			return a.RecordedAt < b.RecordedAt
		}
		if a.WaveID != b.WaveID {
			return a.WaveID < b.WaveID
		}
		if a.Type != b.Type {
			return a.Type < b.Type
		}
		if a.Source != b.Source {
			return a.Source < b.Source
		}
		return a.Sequence < b.Sequence
	})
	return out
}

// orderWaves sorts resolved waves by rollout order: explicit index first, then
// planned/actual start, then wave id.
func orderWaves(in []Wave) []Wave {
	out := append([]Wave(nil), in...)
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Index != b.Index {
			return a.Index < b.Index
		}
		sa := a.PlannedStart
		if sa == 0 {
			sa = a.ActualStart
		}
		sb := b.PlannedStart
		if sb == 0 {
			sb = b.ActualStart
		}
		if sa != sb {
			return sa < sb
		}
		return a.ID < b.ID
	})
	return out
}
