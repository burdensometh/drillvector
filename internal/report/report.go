package report

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"drillvector/internal/model"
	"drillvector/internal/replay"
	"drillvector/internal/revision"
)

type Severity string

const (
	Info     Severity = "info"
	Warning  Severity = "warning"
	Critical Severity = "critical"
)

type Finding struct {
	Code     string   `json:"code"`
	Severity Severity `json:"severity"`
	Message  string   `json:"message"`
	Subjects []string `json:"subjects,omitempty"`
}
type Summary struct {
	PlanID             string         `json:"plan_id"`
	PlanRevision       int64          `json:"plan_revision"`
	EvidenceGeneration int64          `json:"evidence_generation"`
	Estimate           model.Interval `json:"estimate"`
	CompleteBuckets    int            `json:"complete_buckets"`
	RejectedBuckets    int            `json:"rejected_buckets"`
	ExcludedEvidence   int            `json:"excluded_evidence"`
	Findings           []Finding      `json:"findings"`
	Reproducible       bool           `json:"reproducible"`
	Digest             string         `json:"digest"`
}

func Build(a model.Attribution, receipt model.ReplayReceipt) (Summary, error) {
	if a.PlanID == "" || a.Digest == "" {
		return Summary{}, errors.New("attribution is incomplete")
	}
	if receipt.AttributionDigest != a.Digest {
		return Summary{}, errors.New("replay receipt does not bind attribution")
	}
	s := Summary{PlanID: a.PlanID, PlanRevision: a.PlanRevision, EvidenceGeneration: a.EvidenceGeneration, Estimate: a.Interval, ExcludedEvidence: len(a.Excluded), Reproducible: true}
	for _, b := range a.Buckets {
		if b.Contaminated {
			s.RejectedBuckets++
			s.Findings = append(s.Findings, Finding{"INCOMPLETE_BUCKET", Warning, b.Reason, []string{b.Stratum}})
		} else {
			s.CompleteBuckets++
		}
	}
	if a.Interval.Lower <= 0 && a.Interval.Upper >= 0 {
		s.Findings = append(s.Findings, Finding{"INTERVAL_CROSSES_ZERO", Info, "the confidence interval includes no effect", nil})
	}
	if math.IsNaN(a.Interval.Estimate) || math.IsInf(a.Interval.Estimate, 0) {
		s.Findings = append(s.Findings, Finding{"NON_FINITE_ESTIMATE", Critical, "the estimate is not finite", nil})
		s.Reproducible = false
	}
	if a.TopologyRevision != receipt.TopologyRevision || a.EvidenceGeneration != receipt.EvidenceGeneration {
		s.Findings = append(s.Findings, Finding{"RECEIPT_IDENTITY_MISMATCH", Critical, "the receipt pins a different input identity", nil})
		s.Reproducible = false
	}
	sort.Slice(s.Findings, func(i, j int) bool {
		if s.Findings[i].Severity != s.Findings[j].Severity {
			return s.Findings[i].Severity < s.Findings[j].Severity
		}
		return s.Findings[i].Code < s.Findings[j].Code
	})
	s.Digest = ""
	s.Digest, _ = model.CanonicalDigest(s)
	return s, nil
}

type RevisionDiff struct {
	PlanID             string   `json:"plan_id"`
	FromGeneration     int64    `json:"from_generation"`
	ToGeneration       int64    `json:"to_generation"`
	EstimateDelta      float64  `json:"estimate_delta"`
	LowerDelta         float64  `json:"lower_delta"`
	UpperDelta         float64  `json:"upper_delta"`
	ChangedBuckets     []string `json:"changed_buckets"`
	NewExclusions      []string `json:"new_exclusions"`
	ResolvedExclusions []string `json:"resolved_exclusions"`

	// Identity-aware classification: the diff distinguishes a change in the
	// analyzed sample set (contamination/exclusion rules, windows, evidence
	// generation) from a change in the estimator (method version, parameters,
	// seed).
	FromIdentityDigest string   `json:"from_identity_digest,omitempty"`
	ToIdentityDigest   string   `json:"to_identity_digest,omitempty"`
	ScopeEqual         bool     `json:"scope_equal"`
	SampleSetChanged   bool     `json:"sample_set_changed"`
	EstimatorChanged   bool     `json:"estimator_changed"`
	RulesChanged       bool     `json:"rules_changed"`
	Classification     string   `json:"classification,omitempty"`
	ChangeKinds        []string `json:"change_kinds,omitempty"`
}

func Compare(a, b model.Attribution) (RevisionDiff, error) {
	if a.PlanID != b.PlanID || a.PlanRevision != b.PlanRevision {
		return RevisionDiff{}, errors.New("attributions belong to different plan revisions")
	}
	d := RevisionDiff{PlanID: a.PlanID, FromGeneration: a.EvidenceGeneration, ToGeneration: b.EvidenceGeneration, EstimateDelta: b.Interval.Estimate - a.Interval.Estimate, LowerDelta: b.Interval.Lower - a.Interval.Lower, UpperDelta: b.Interval.Upper - a.Interval.Upper}
	oldBuckets := map[string]model.Bucket{}
	for _, x := range a.Buckets {
		oldBuckets[x.Stratum] = x
	}
	for _, x := range b.Buckets {
		old, ok := oldBuckets[x.Stratum]
		if !ok || old.TreatmentN != x.TreatmentN || old.ControlN != x.ControlN || old.TreatmentSum != x.TreatmentSum || old.ControlSum != x.ControlSum || old.Contaminated != x.Contaminated {
			d.ChangedBuckets = append(d.ChangedBuckets, x.Stratum)
		}
	}
	for id := range b.Excluded {
		if _, ok := a.Excluded[id]; !ok {
			d.NewExclusions = append(d.NewExclusions, id)
		}
	}
	for id := range a.Excluded {
		if _, ok := b.Excluded[id]; !ok {
			d.ResolvedExclusions = append(d.ResolvedExclusions, id)
		}
	}
	sort.Strings(d.ChangedBuckets)
	sort.Strings(d.NewExclusions)
	sort.Strings(d.ResolvedExclusions)
	if rc, err := revision.Compare(a, b); err == nil {
		d.FromIdentityDigest = rc.FromIdentityDigest
		d.ToIdentityDigest = rc.ToIdentityDigest
		d.ScopeEqual = rc.ScopeEqual
		d.SampleSetChanged = rc.SampleSetChanged
		d.EstimatorChanged = rc.EstimatorChanged
		d.RulesChanged = rc.RulesChanged
		d.Classification = rc.Classification
		d.ChangeKinds = rc.ChangeKinds
	}
	return d, nil
}

func Explain(s Summary) string {
	var b strings.Builder
	fmt.Fprintf(&b, "plan %s revision %d at evidence generation %d: estimate %.6f, interval [%.6f, %.6f]. ", s.PlanID, s.PlanRevision, s.EvidenceGeneration, s.Estimate.Estimate, s.Estimate.Lower, s.Estimate.Upper)
	fmt.Fprintf(&b, "%d complete buckets, %d rejected buckets, %d excluded evidence rows.", s.CompleteBuckets, s.RejectedBuckets, s.ExcludedEvidence)
	if len(s.Findings) > 0 {
		b.WriteString(" Findings: ")
		for i, f := range s.Findings {
			if i > 0 {
				b.WriteString("; ")
			}
			fmt.Fprintf(&b, "%s: %s", f.Code, f.Message)
		}
	}
	return b.String()
}

func History(records []replay.Record) ([]RevisionDiff, error) {
	if len(records) < 2 {
		return nil, nil
	}
	sort.Slice(records, func(i, j int) bool {
		return records[i].Result.EvidenceGeneration < records[j].Result.EvidenceGeneration
	})
	out := make([]RevisionDiff, 0, len(records)-1)
	for i := 1; i < len(records); i++ {
		d, err := Compare(records[i-1].Result, records[i].Result)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, nil
}
