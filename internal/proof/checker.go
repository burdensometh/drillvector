package proof

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"drillvector/internal/attribution"
	"drillvector/internal/intervals"
	"drillvector/internal/model"
	"drillvector/internal/planner"
	"drillvector/internal/stats"
	"drillvector/internal/topology"
)

type Check struct {
	Code     string   `json:"code"`
	Passed   bool     `json:"passed"`
	Message  string   `json:"message"`
	Subjects []string `json:"subjects,omitempty"`
}
type Result struct {
	PlanID             string  `json:"plan_id"`
	PlanRevision       int64   `json:"plan_revision"`
	EvidenceGeneration int64   `json:"evidence_generation"`
	Checks             []Check `json:"checks"`
	Passed             bool    `json:"passed"`
	Digest             string  `json:"digest"`
}
type Checker struct {
	Graph     *topology.Graph
	Tolerance float64
}

func (c *Checker) Run(plan model.Plan, snapshot model.EvidenceSnapshot, a model.Attribution, pre, post model.Window) (Result, error) {
	if c.Graph == nil {
		return Result{}, errors.New("graph is required")
	}
	if c.Tolerance == 0 {
		c.Tolerance = 1e-9
	}
	r := Result{PlanID: plan.ID, PlanRevision: plan.Revision, EvidenceGeneration: snapshot.Generation, Passed: true}
	add := func(code string, passed bool, message string, subjects ...string) {
		r.Checks = append(r.Checks, Check{code, passed, message, subjects})
		if !passed {
			r.Passed = false
		}
	}
	add("PLAN_IDENTITY", a.PlanID == plan.ID && a.PlanRevision == plan.Revision, "attribution pins the requested plan revision", plan.ID)
	add("TOPOLOGY_IDENTITY", plan.TopologyRevision == c.Graph.Revision() && a.TopologyRevision == plan.TopologyRevision, "plan and attribution pin the loaded topology", plan.TopologyRevision)
	add("EVIDENCE_IDENTITY", a.EvidenceGeneration == snapshot.Generation, "attribution pins the supplied evidence generation", fmt.Sprint(snapshot.Generation))
	add("WINDOWS_DISJOINT", pre.Valid() && post.Valid() && !pre.Overlaps(post), "pre and post windows are non-empty and disjoint")
	add("COHORT_BALANCE", planner.ValidateBalance(plan) == nil, "every assignment stratum contains treatment and control")
	ref, err := attribution.IndependentReference(plan, snapshot, pre, post)
	if err != nil {
		add("INDEPENDENT_REFERENCE", false, err.Error())
	} else {
		add("INDEPENDENT_REFERENCE", math.Abs(ref-a.Interval.Estimate) <= c.Tolerance, "independent difference-in-differences agrees with the reported estimate")
	}
	add("FINITE_INTERVAL", finite(a.Interval.Estimate) && finite(a.Interval.Lower) && finite(a.Interval.Upper), "reported interval values are finite")
	add("ORDERED_INTERVAL", a.Interval.Lower <= a.Interval.Estimate && a.Interval.Estimate <= a.Interval.Upper, "estimate lies inside its interval")
	c.checkBuckets(&r, a, pre, post)
	c.checkExposure(&r, plan, a)
	c.checkEvidence(&r, plan, snapshot, pre, post)
	sort.Slice(r.Checks, func(i, j int) bool { return r.Checks[i].Code < r.Checks[j].Code })
	r.Digest = ""
	r.Digest, _ = model.CanonicalDigest(r)
	return r, nil
}

func (c *Checker) checkBuckets(r *Result, a model.Attribution, pre, post model.Window) {
	seen := map[string]bool{}
	for _, b := range a.Buckets {
		if seen[b.Stratum] {
			appendCheck(r, "UNIQUE_BUCKETS", false, "duplicate bucket", b.Stratum)
		}
		seen[b.Stratum] = true
		if b.WindowStart != post.Start || b.WindowEnd != post.End {
			appendCheck(r, "BUCKET_WINDOW", false, "bucket uses a different post window", b.Stratum)
		}
		if !b.Contaminated && (b.TreatmentN == 0 || b.ControlN == 0) {
			appendCheck(r, "BUCKET_COUNTS", false, "complete bucket lacks a cohort", b.Stratum)
		}
	}
	if len(seen) > 0 {
		appendCheck(r, "BUCKETS_PRESENT", true, "at least one analysis bucket is present")
	}
}

func (c *Checker) checkExposure(r *Result, plan model.Plan, a model.Attribution) {
	expected := map[string]float64{}
	targets := make([]string, 0, len(plan.Perturbations))
	for _, p := range plan.Perturbations {
		targets = append(targets, p.ServiceID)
	}
	batch, err := c.Graph.ExposureBatch(targets, 1e-12, 2000)
	if err != nil {
		appendCheck(r, "EXPOSURE_RECOMPUTE", false, err.Error(), targets...)
	} else {
		for _, x := range batch {
			for id, v := range x {
				if v > expected[id] {
					expected[id] = v
				}
			}
		}
	}
	bad := []string{}
	for id, want := range expected {
		if math.Abs(a.Exposure[id]-want) > c.Tolerance {
			bad = append(bad, id)
		}
	}
	sort.Strings(bad)
	appendCheck(r, "EXPOSURE_RECOMPUTE", len(bad) == 0, "exposure map matches an independent graph recomputation", bad...)
}

func (c *Checker) checkEvidence(r *Result, plan model.Plan, snapshot model.EvidenceSnapshot, pre, post model.Window) {
	assign := planner.AssignmentMap(plan)
	positions := map[string]string{}
	duplicates := []string{}
	conflicts := []string{}
	windows := []model.Window{}
	for _, e := range snapshot.Events {
		key := fmt.Sprintf("%s/%d", e.Source, e.Sequence)
		d, _ := model.CanonicalDigest(e)
		if old, ok := positions[key]; ok {
			duplicates = append(duplicates, e.ID)
			if old != d {
				conflicts = append(conflicts, e.ID)
			}
		} else {
			positions[key] = d
		}
		if _, ok := assign[e.UnitID]; ok && (pre.Contains(e.EventTime) || post.Contains(e.EventTime)) {
			windows = append(windows, model.Window{Start: e.EventTime, End: e.EventTime + 1})
		}
	}
	appendCheck(r, "NO_POSITION_CONFLICT", len(conflicts) == 0, "no source position contains conflicting evidence", conflicts...)
	appendCheck(r, "NO_DUPLICATE_ROWS", len(duplicates) == 0, "frozen snapshot contains one row per source position", duplicates...)
	coverage, _ := intervals.Coverage(model.Window{Start: pre.Start, End: post.End}, windows)
	appendCheck(r, "EVIDENCE_COVERAGE", coverage > 0, "evidence intersects the requested analysis horizon", fmt.Sprintf("coverage=%.9f", coverage))
}

func appendCheck(r *Result, code string, passed bool, message string, subjects ...string) {
	r.Checks = append(r.Checks, Check{Code: code, Passed: passed, Message: message, Subjects: subjects})
	if !passed {
		r.Passed = false
	}
}
func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

func CompareResults(a, b Result) error {
	if a.PlanID != b.PlanID || a.PlanRevision != b.PlanRevision || a.EvidenceGeneration != b.EvidenceGeneration {
		return errors.New("proof identities differ")
	}
	if a.Digest != b.Digest {
		return fmt.Errorf("proof digests differ: %s != %s", a.Digest, b.Digest)
	}
	return nil
}

func ExplainFailure(r Result) string {
	var lines []string
	for _, c := range r.Checks {
		if !c.Passed {
			line := c.Code + ": " + c.Message
			if len(c.Subjects) > 0 {
				line += " (" + strings.Join(c.Subjects, ", ") + ")"
			}
			lines = append(lines, line)
		}
	}
	return strings.Join(lines, "; ")
}

// BucketOracle recomputes the point estimate from already aggregated buckets.
// It is weaker than the event-level reference but useful for detecting report
// serialization or replay corruption without the raw evidence file.
func BucketOracle(a model.Attribution) (float64, error) {
	var values, weights []float64
	for _, b := range a.Buckets {
		if b.Contaminated || b.TreatmentN == 0 || b.ControlN == 0 {
			continue
		}
		tPost := b.TreatmentSum / float64(b.TreatmentN)
		cPost := b.ControlSum / float64(b.ControlN)
		values = append(values, (tPost-b.TreatmentPre)-(cPost-b.ControlPre))
		weights = append(weights, float64(b.TreatmentN+b.ControlN))
	}
	return stats.WeightedMean(values, weights)
}
