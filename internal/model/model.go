package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

// Service is a locally simulated production service. Zone and Class are used
// as assignment strata; Labels carry stable operator-owned dimensions.
type Service struct {
	ID       string            `json:"id"`
	Zone     string            `json:"zone"`
	Class    string            `json:"class"`
	Capacity float64           `json:"capacity"`
	Labels   map[string]string `json:"labels,omitempty"`
}

// Dependency describes the observed share of upstream traffic sent to a
// downstream service. Weight is a fraction in [0,1], not a request count.
type Dependency struct {
	From       string  `json:"from"`
	To         string  `json:"to"`
	Weight     float64 `json:"weight"`
	SampleSize int64   `json:"sample_size"`
	ObservedAt int64   `json:"observed_at"`
}

type TopologySnapshot struct {
	Revision  string       `json:"revision"`
	CreatedAt int64        `json:"created_at"`
	Services  []Service    `json:"services"`
	Edges     []Dependency `json:"edges"`
}

type PerturbationKind string

const (
	Latency     PerturbationKind = "latency"
	ErrorRate   PerturbationKind = "error_rate"
	Unavailable PerturbationKind = "unavailable"
)

type Perturbation struct {
	ID        string           `json:"id"`
	ServiceID string           `json:"service_id"`
	Kind      PerturbationKind `json:"kind"`
	Magnitude float64          `json:"magnitude"`
	Start     int64            `json:"start"`
	End       int64            `json:"end"`
}

type Cohort string

const (
	Treatment Cohort = "treatment"
	Control   Cohort = "control"
)

type Assignment struct {
	UnitID  string `json:"unit_id"`
	Stratum string `json:"stratum"`
	Cohort  Cohort `json:"cohort"`
	Bucket  uint64 `json:"bucket"`
}

// Covariate is the frozen candidate record used to select a one-to-one
// control for a treatment unit. Only candidates from the same service are
// eligible.
type Covariate struct {
	UnitID    string            `json:"unit_id"`
	ServiceID string            `json:"service_id"`
	Zone      string            `json:"zone"`
	Class     string            `json:"class"`
	Baseline  float64           `json:"baseline"`
	Traffic   float64           `json:"traffic"`
	Labels    map[string]string `json:"labels,omitempty"`
}

// MatchWeights is the distance metric. A published pairing pins this value
// together with the covariates it was computed from.
type MatchWeights struct {
	Baseline      float64 `json:"baseline"`
	Traffic       float64 `json:"traffic"`
	ZoneMismatch  float64 `json:"zone_mismatch"`
	ClassMismatch float64 `json:"class_mismatch"`
	LabelMismatch float64 `json:"label_mismatch"`
}

// Pair is one treatment unit and the single control unit selected for it.
type Pair struct {
	Treatment  string             `json:"treatment"`
	Control    string             `json:"control"`
	Distance   float64            `json:"distance"`
	Stratum    string             `json:"stratum"`
	Components map[string]float64 `json:"components"`
}

// Pairing is an immutable, published one-to-one assignment. It records the
// exact distance metric and covariate snapshot used to produce the pairs so
// that later candidate changes cannot rewrite history.
type Pairing struct {
	PlanID           string       `json:"plan_id"`
	PlanRevision     int64        `json:"plan_revision"`
	TopologyRevision string       `json:"topology_revision,omitempty"`
	Weights          MatchWeights `json:"weights"`
	MaxDistance      float64      `json:"max_distance"`
	Covariates       []Covariate  `json:"covariates"`
	Pairs            []Pair       `json:"pairs"`
	CreatedAt        int64        `json:"created_at"`
	Digest           string       `json:"digest,omitempty"`
}

type PlanState string

const (
	PlanDraft     PlanState = "draft"
	PlanScheduled PlanState = "scheduled"
	PlanRunning   PlanState = "running"
	PlanSealed    PlanState = "sealed"
	PlanCancelled PlanState = "cancelled"
)

type Plan struct {
	ID               string         `json:"id"`
	Revision         int64          `json:"revision"`
	TopologyRevision string         `json:"topology_revision"`
	Seed             uint64         `json:"seed"`
	State            PlanState      `json:"state"`
	Start            int64          `json:"start"`
	End              int64          `json:"end"`
	Metric           string         `json:"metric"`
	Assignments      []Assignment   `json:"assignments"`
	Perturbations    []Perturbation `json:"perturbations"`
	CreatedAt        int64          `json:"created_at"`
}

type EvidenceKind string

const (
	RequestEvidence EvidenceKind = "request"
	FaultEvidence   EvidenceKind = "fault"
	ClockEvidence   EvidenceKind = "clock"
)

// Evidence is immutable. A retry shares LogicalRequest with its siblings but
// has a distinct Attempt and ID.
type Evidence struct {
	ID             string            `json:"id"`
	Source         string            `json:"source"`
	Sequence       uint64            `json:"sequence"`
	ObservedAt     int64             `json:"observed_at"`
	EventTime      int64             `json:"event_time"`
	Kind           EvidenceKind      `json:"kind"`
	ServiceID      string            `json:"service_id"`
	UnitID         string            `json:"unit_id,omitempty"`
	LogicalRequest string            `json:"logical_request,omitempty"`
	Attempt        int               `json:"attempt,omitempty"`
	Metric         string            `json:"metric,omitempty"`
	Value          float64           `json:"value,omitempty"`
	Success        bool              `json:"success"`
	PerturbationID string            `json:"perturbation_id,omitempty"`
	Attributes     map[string]string `json:"attributes,omitempty"`
}

type EvidenceSnapshot struct {
	Generation int64      `json:"generation"`
	Digest     string     `json:"digest"`
	Count      int        `json:"count"`
	Events     []Evidence `json:"events"`
}

type Window struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"`
}

func (w Window) Valid() bool { return w.Start < w.End }

func (w Window) Contains(t int64) bool { return t >= w.Start && t < w.End }

func (w Window) Overlaps(other Window) bool {
	return w.Start < other.End && other.Start < w.End
}

type Bucket struct {
	Stratum      string  `json:"stratum"`
	WindowStart  int64   `json:"window_start"`
	WindowEnd    int64   `json:"window_end"`
	TreatmentN   int     `json:"treatment_n"`
	ControlN     int     `json:"control_n"`
	TreatmentSum float64 `json:"treatment_sum"`
	ControlSum   float64 `json:"control_sum"`
	TreatmentPre float64 `json:"treatment_pre"`
	ControlPre   float64 `json:"control_pre"`
	Contaminated bool    `json:"contaminated"`
	Reason       string  `json:"reason,omitempty"`
}

type Interval struct {
	Estimate float64 `json:"estimate"`
	Lower    float64 `json:"lower"`
	Upper    float64 `json:"upper"`
	Level    float64 `json:"level"`
}

type Attribution struct {
	PlanID             string             `json:"plan_id"`
	PlanRevision       int64              `json:"plan_revision"`
	TopologyRevision   string             `json:"topology_revision"`
	EvidenceGeneration int64              `json:"evidence_generation"`
	Metric             string             `json:"metric"`
	Method             string             `json:"method"`
	Interval           Interval           `json:"interval"`
	Buckets            []Bucket           `json:"buckets"`
	Excluded           map[string]string  `json:"excluded"`
	Exposure           map[string]float64 `json:"exposure"`
	CreatedAt          int64              `json:"created_at"`
	Digest             string             `json:"digest"`
}

type ReplayReceipt struct {
	ID                 string `json:"id"`
	PlanID             string `json:"plan_id"`
	PlanRevision       int64  `json:"plan_revision"`
	TopologyRevision   string `json:"topology_revision"`
	EvidenceGeneration int64  `json:"evidence_generation"`
	AttributionDigest  string `json:"attribution_digest"`
	PreviousDigest     string `json:"previous_digest,omitempty"`
	Changed            bool   `json:"changed"`
	CreatedAt          int64  `json:"created_at"`
}

func CanonicalDigest(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:]), nil
}

func StableServices(in []Service) []Service {
	out := append([]Service(nil), in...)
	for i := range out {
		if out[i].Labels != nil {
			labels := make(map[string]string, len(out[i].Labels))
			for k, v := range out[i].Labels {
				labels[k] = v
			}
			out[i].Labels = labels
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func StableEdges(in []Dependency) []Dependency {
	out := append([]Dependency(nil), in...)
	sort.Slice(out, func(i, j int) bool {
		if out[i].From != out[j].From {
			return out[i].From < out[j].From
		}
		return out[i].To < out[j].To
	})
	return out
}

func ValidateService(s Service) error {
	if strings.TrimSpace(s.ID) == "" {
		return errors.New("service id is required")
	}
	if strings.TrimSpace(s.Zone) == "" {
		return fmt.Errorf("service %s has no zone", s.ID)
	}
	if strings.TrimSpace(s.Class) == "" {
		return fmt.Errorf("service %s has no class", s.ID)
	}
	if math.IsNaN(s.Capacity) || math.IsInf(s.Capacity, 0) || s.Capacity <= 0 {
		return fmt.Errorf("service %s has invalid capacity", s.ID)
	}
	return nil
}

func ValidateDependency(d Dependency) error {
	if d.From == "" || d.To == "" {
		return errors.New("dependency endpoints are required")
	}
	if d.From == d.To {
		return fmt.Errorf("self dependency %s is not supported", d.From)
	}
	if math.IsNaN(d.Weight) || math.IsInf(d.Weight, 0) || d.Weight < 0 || d.Weight > 1 {
		return fmt.Errorf("dependency %s->%s has invalid weight", d.From, d.To)
	}
	if d.SampleSize < 0 {
		return fmt.Errorf("dependency %s->%s has negative sample size", d.From, d.To)
	}
	return nil
}

func ValidatePerturbation(p Perturbation) error {
	if p.ID == "" || p.ServiceID == "" {
		return errors.New("perturbation id and service are required")
	}
	if p.Start >= p.End {
		return fmt.Errorf("perturbation %s has empty interval", p.ID)
	}
	if math.IsNaN(p.Magnitude) || math.IsInf(p.Magnitude, 0) || p.Magnitude < 0 {
		return fmt.Errorf("perturbation %s has invalid magnitude", p.ID)
	}
	switch p.Kind {
	case Latency, ErrorRate, Unavailable:
	default:
		return fmt.Errorf("perturbation %s has unknown kind %q", p.ID, p.Kind)
	}
	return nil
}

func ValidateEvidence(e Evidence) error {
	if e.ID == "" || e.Source == "" || e.ServiceID == "" {
		return errors.New("evidence identity is incomplete")
	}
	if e.Sequence == 0 {
		return fmt.Errorf("evidence %s has zero sequence", e.ID)
	}
	if e.EventTime <= 0 {
		return fmt.Errorf("evidence %s has invalid event time", e.ID)
	}
	if math.IsNaN(e.Value) || math.IsInf(e.Value, 0) {
		return fmt.Errorf("evidence %s has non-finite value", e.ID)
	}
	if e.Kind == RequestEvidence && (e.UnitID == "" || e.Metric == "") {
		return fmt.Errorf("request evidence %s lacks unit or metric", e.ID)
	}
	return nil
}

func NormalizeMetric(name string) (string, error) {
	name = strings.ToLower(strings.TrimSpace(name))
	switch name {
	case "latency", "latency_ms", "duration_ms":
		return "latency_ms", nil
	case "errors", "error_rate", "failure_rate":
		return "error_rate", nil
	case "throughput", "requests_per_second", "rps":
		return "requests_per_second", nil
	case "":
		return "", errors.New("metric is required")
	default:
		return name, nil
	}
}

func NowUnixNano() int64 { return time.Now().UTC().UnixNano() }
