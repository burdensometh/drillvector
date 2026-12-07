// Package baseline corrects an experiment attribution against a frozen,
// unperturbed reference service. A drill can lift the observed metric in both
// the treatment and control cohorts because of common background movement;
// the reference service measures that movement on its own pinned time windows.
//
// Every correction is content-addressed and recomputable: the reference pins
// the topology revision, service and exact windows; the report pins the plan,
// topology and evidence generation revisions. When the reference itself is
// perturbed, or its windows lack sufficient evidence coverage, the affected
// buckets are reported as uncorrectable with an explicit reason. There is no
// fallback that borrows another service or another window.
package baseline

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"drillvector/internal/model"
	"drillvector/internal/planner"
	"drillvector/internal/stats"
	"drillvector/internal/topology"
)

// Reference is the frozen citation of an unperturbed baseline service and the
// reference time windows. It carries no observations itself: evidence stays
// in the immutable journal and is selected by generation at correction time.
type Reference struct {
	ID               string       `json:"id"`
	TopologyRevision string       `json:"topology_revision"`
	ServiceID        string       `json:"service_id"`
	Metric           string       `json:"metric"`
	PreWindow        model.Window `json:"pre_window"`
	PostWindow       model.Window `json:"post_window"`
	// MinimumSamples is the smallest acceptable baseline sample count per
	// reference window. Zero defaults to two, matching the attribution engine.
	MinimumSamples int    `json:"minimum_samples,omitempty"`
	Digest         string `json:"digest"`
}

// NewReference validates and freezes a baseline citation. The digest covers
// the full citation, so any change to the service, metric or windows produces
// a distinct reference and therefore a distinct correction chain.
func NewReference(id, topologyRevision, serviceID, metric string, pre, post model.Window, minimumSamples int) (Reference, error) {
	r := Reference{ID: strings.TrimSpace(id), TopologyRevision: topologyRevision, ServiceID: strings.TrimSpace(serviceID), Metric: strings.TrimSpace(metric), PreWindow: pre, PostWindow: post, MinimumSamples: minimumSamples}
	if err := r.validate(); err != nil {
		return Reference{}, err
	}
	r.Digest = ""
	d, err := model.CanonicalDigest(r)
	if err != nil {
		return Reference{}, err
	}
	r.Digest = d
	return r, nil
}

func (r Reference) validate() error {
	if r.ID == "" {
		return errors.New("baseline reference id is required")
	}
	if r.TopologyRevision == "" {
		return errors.New("baseline reference must pin a topology revision")
	}
	if r.ServiceID == "" {
		return errors.New("baseline service is required")
	}
	if r.Metric == "" {
		return errors.New("baseline metric is required")
	}
	if !r.PreWindow.Valid() || !r.PostWindow.Valid() {
		return errors.New("baseline reference windows must be non-empty")
	}
	if r.PreWindow.Overlaps(r.PostWindow) {
		return errors.New("baseline reference windows overlap")
	}
	if r.MinimumSamples < 0 {
		return errors.New("baseline minimum samples must not be negative")
	}
	return nil
}

func (r Reference) minimum() int {
	if r.MinimumSamples > 0 {
		return r.MinimumSamples
	}
	return 2
}

// Status values mark whether a bucket's residual change can be trusted.
const (
	// StatusCorrectable means the frozen baseline covered both windows and was
	// never perturbed, so the common drift subtraction is valid.
	StatusCorrectable = "correctable"
	// StatusUncorrectable means the bucket cannot be corrected for the stated
	// reason; drift fields stay zero and no external data is substituted.
	StatusUncorrectable = "uncorrectable"
)

// Explicit uncorrectable reasons. These strings are part of the frozen report
// contract and are matched by the proof-side verifier.
const (
	ReasonBaselinePerturbed        = "baseline service was perturbed during a reference window"
	ReasonBaselineCoverage         = "baseline reference window lacks sufficient evidence coverage"
	ReasonInsufficientObservations = "insufficient paired cohort observations"
)

// CorrectionBucket is the per-window decomposition for one assignment stratum.
// The cohort raw changes, the baseline common drift and the residual changes
// are listed separately so an operator can see how much of the observed lift
// is shared background movement and how much remains after subtraction.
type CorrectionBucket struct {
	Stratum     string `json:"stratum"`
	WindowStart int64  `json:"window_start"`
	WindowEnd   int64  `json:"window_end"`
	Status      string `json:"status"`
	Reason      string `json:"reason,omitempty"`

	TreatmentN    int     `json:"treatment_n"`
	ControlN      int     `json:"control_n"`
	TreatmentPre  float64 `json:"treatment_pre"`
	TreatmentPost float64 `json:"treatment_post"`
	ControlPre    float64 `json:"control_pre"`
	ControlPost   float64 `json:"control_post"`

	// Raw pre-to-post movement observed in each cohort.
	TreatmentRawChange float64 `json:"treatment_raw_change"`
	ControlRawChange   float64 `json:"control_raw_change"`

	BaselineN    int     `json:"baseline_n"`
	BaselinePre  float64 `json:"baseline_pre"`
	BaselinePost float64 `json:"baseline_post"`
	// CommonDrift is the baseline service's own pre-to-post movement, i.e. the
	// shared background component attributed to both cohorts. Zero when the
	// bucket is uncorrectable.
	CommonDrift float64 `json:"common_drift"`

	// Residual changes after subtracting the common drift.
	TreatmentResidual float64 `json:"treatment_residual"`
	ControlResidual   float64 `json:"control_residual"`
	// ResidualDifferenceInDifferences is the residual treatment minus residual
	// control change; it equals the raw difference-in-differences for every
	// correctable bucket.
	ResidualDifferenceInDifferences float64 `json:"residual_difference_in_differences"`

	BaselineEvidenceIDs []string `json:"baseline_evidence_ids,omitempty"`
	PerturbationIDs     []string `json:"perturbation_ids,omitempty"`
}

// CorrectionReport is one immutable correction revision. Its digest covers all
// buckets and exclusion reasons, so a later recomputation can be compared bit
// for bit.
type CorrectionReport struct {
	PlanID             string             `json:"plan_id"`
	PlanRevision       int64              `json:"plan_revision"`
	TopologyRevision   string             `json:"topology_revision"`
	EvidenceGeneration int64              `json:"evidence_generation"`
	AttributionDigest  string             `json:"attribution_digest"`
	Metric             string             `json:"metric"`
	Reference          Reference          `json:"reference"`
	Buckets            []CorrectionBucket `json:"buckets"`
	Excluded           map[string]string  `json:"excluded"`
	// ResidualEffect is the sample-weighted mean of the correctable buckets'
	// residual difference-in-differences. Zero when no bucket is correctable.
	ResidualEffect float64 `json:"residual_effect"`
	Correctable    int     `json:"correctable"`
	Uncorrectable  int     `json:"uncorrectable"`
	CreatedAt      int64   `json:"created_at"`
	Digest         string  `json:"digest"`
}

// Corrector binds a frozen reference to the loaded topology revision.
type Corrector struct {
	Graph     *topology.Graph
	Reference Reference
}

type cohortValues struct{ tPre, tPost, cPre, cPost []float64 }
type baselineSeries struct {
	pre, post       []float64
	preIDs, postIDs []string
	perturbationIDs []string
}

// Correct decomposes the frozen evidence generation against the reference.
// The attribution digest of the same plan/evidence/options tuple is pinned so
// the correction can always be tied back to the report whose buckets share it.
func (c *Corrector) Correct(plan model.Plan, snapshot model.EvidenceSnapshot, attributionDigest string, excluded map[string]string, createdAt int64) (CorrectionReport, error) {
	if c == nil || c.Graph == nil {
		return CorrectionReport{}, errors.New("topology is required")
	}
	if err := c.Reference.validate(); err != nil {
		return CorrectionReport{}, err
	}
	if c.Reference.Digest == "" {
		return CorrectionReport{}, errors.New("baseline reference must be frozen with a digest")
	}
	if plan.TopologyRevision != c.Graph.Revision() {
		return CorrectionReport{}, errors.New("plan topology revision mismatch")
	}
	if c.Reference.TopologyRevision != c.Graph.Revision() {
		return CorrectionReport{}, errors.New("baseline reference topology revision mismatch")
	}
	if _, ok := c.Graph.Service(c.Reference.ServiceID); !ok {
		return CorrectionReport{}, fmt.Errorf("baseline service %s is not in the frozen topology", c.Reference.ServiceID)
	}
	if c.Reference.Metric != plan.Metric {
		return CorrectionReport{}, fmt.Errorf("baseline metric %s does not match plan metric %s", c.Reference.Metric, plan.Metric)
	}

	baseline, baselineReason := c.collectBaseline(plan, snapshot)
	assign := planner.AssignmentMap(plan)
	contaminated := contaminatedUnits(plan, snapshot)
	by := map[string]*cohortValues{}
	exclusion := map[string]string{}
	seenLogical := map[string]bool{}
	for _, ev := range snapshot.Events {
		if ev.Kind != model.RequestEvidence || ev.Metric != plan.Metric {
			continue
		}
		a, ok := assign[ev.UnitID]
		if !ok {
			exclusion[ev.ID] = "unit is not assigned"
			continue
		}
		if contaminated[ev.UnitID] {
			exclusion[ev.ID] = "unit was exposed to overlapping perturbations"
			continue
		}
		if ev.LogicalRequest != "" {
			key := ev.UnitID + "\x00" + ev.LogicalRequest
			if seenLogical[key] {
				exclusion[ev.ID] = "retry attempt deduplicated"
				continue
			}
			seenLogical[key] = true
		}
		if !c.Reference.PreWindow.Contains(ev.EventTime) && !c.Reference.PostWindow.Contains(ev.EventTime) {
			continue
		}
		v := by[a.Stratum]
		if v == nil {
			v = &cohortValues{}
			by[a.Stratum] = v
		}
		switch {
		case a.Cohort == model.Treatment && c.Reference.PreWindow.Contains(ev.EventTime):
			v.tPre = append(v.tPre, ev.Value)
		case a.Cohort == model.Treatment && c.Reference.PostWindow.Contains(ev.EventTime):
			v.tPost = append(v.tPost, ev.Value)
		case a.Cohort == model.Control && c.Reference.PreWindow.Contains(ev.EventTime):
			v.cPre = append(v.cPre, ev.Value)
		case a.Cohort == model.Control && c.Reference.PostWindow.Contains(ev.EventTime):
			v.cPost = append(v.cPost, ev.Value)
		}
	}
	// Evidence excluded by the owning attribution stays excluded here, so the
	// same revision's buckets and exclusion reasons recompute identically.
	for id, reason := range excluded {
		exclusion[id] = reason
	}

	keys := make([]string, 0, len(by))
	for k := range by {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	buckets := make([]CorrectionBucket, 0, len(keys))
	var residualValues, residualWeights []float64
	correctable, uncorrectable := 0, 0
	for _, k := range keys {
		v := by[k]
		b := CorrectionBucket{Stratum: k, WindowStart: c.Reference.PostWindow.Start, WindowEnd: c.Reference.PostWindow.End, TreatmentN: len(v.tPost), ControlN: len(v.cPost)}
		if len(v.tPre) < c.Reference.minimum() || len(v.tPost) < c.Reference.minimum() || len(v.cPre) < c.Reference.minimum() || len(v.cPost) < c.Reference.minimum() {
			b.Status = StatusUncorrectable
			b.Reason = ReasonInsufficientObservations
			buckets = append(buckets, b)
			uncorrectable++
			continue
		}
		b.TreatmentPre, _ = stats.Mean(v.tPre)
		b.TreatmentPost, _ = stats.Mean(v.tPost)
		b.ControlPre, _ = stats.Mean(v.cPre)
		b.ControlPost, _ = stats.Mean(v.cPost)
		b.TreatmentRawChange = b.TreatmentPost - b.TreatmentPre
		b.ControlRawChange = b.ControlPost - b.ControlPre
		if baselineReason != "" {
			b.Status = StatusUncorrectable
			b.Reason = baselineReason
			b.BaselineN = len(baseline.pre) + len(baseline.post)
			b.BaselineEvidenceIDs = append(append([]string(nil), baseline.preIDs...), baseline.postIDs...)
			b.PerturbationIDs = append([]string(nil), baseline.perturbationIDs...)
			sort.Strings(b.BaselineEvidenceIDs)
			sort.Strings(b.PerturbationIDs)
			buckets = append(buckets, b)
			uncorrectable++
			continue
		}
		b.Status = StatusCorrectable
		b.BaselineN = len(baseline.pre) + len(baseline.post)
		b.BaselinePre, _ = stats.Mean(baseline.pre)
		b.BaselinePost, _ = stats.Mean(baseline.post)
		b.CommonDrift = b.BaselinePost - b.BaselinePre
		b.TreatmentResidual = b.TreatmentRawChange - b.CommonDrift
		b.ControlResidual = b.ControlRawChange - b.CommonDrift
		b.ResidualDifferenceInDifferences = b.TreatmentResidual - b.ControlResidual
		b.BaselineEvidenceIDs = append(append([]string(nil), baseline.preIDs...), baseline.postIDs...)
		sort.Strings(b.BaselineEvidenceIDs)
		buckets = append(buckets, b)
		correctable++
		residualValues = append(residualValues, b.ResidualDifferenceInDifferences)
		residualWeights = append(residualWeights, float64(b.TreatmentN+b.ControlN))
	}
	effect := 0.0
	if len(residualValues) > 0 {
		effect, _ = stats.WeightedMean(residualValues, residualWeights)
	}
	report := CorrectionReport{PlanID: plan.ID, PlanRevision: plan.Revision, TopologyRevision: plan.TopologyRevision, EvidenceGeneration: snapshot.Generation, AttributionDigest: attributionDigest, Metric: plan.Metric, Reference: c.Reference, Buckets: buckets, Excluded: exclusion, ResidualEffect: effect, Correctable: correctable, Uncorrectable: uncorrectable}
	// CreatedAt is receipt metadata, not analysis content: the digest covers
	// only the recomputable decomposition so identical frozen inputs always
	// reproduce the same revision. The wall-clock stamp is applied afterwards.
	d, err := model.CanonicalDigest(report.digestView())
	if err != nil {
		return CorrectionReport{}, err
	}
	report.Digest = d
	report.CreatedAt = createdAt
	return report, nil
}

// digestView returns exactly the recomputable content of a report, excluding
// the wall-clock receipt time and the digest itself. It must stay field-for-
// field in sync with CorrectionReport; TestDigestViewCoversReport guards it.
func (r CorrectionReport) digestView() digestableReport {
	return digestableReport{
		PlanID: r.PlanID, PlanRevision: r.PlanRevision, TopologyRevision: r.TopologyRevision,
		EvidenceGeneration: r.EvidenceGeneration, AttributionDigest: r.AttributionDigest, Metric: r.Metric,
		Reference: r.Reference, Buckets: r.Buckets, Excluded: r.Excluded,
		ResidualEffect: r.ResidualEffect, Correctable: r.Correctable, Uncorrectable: r.Uncorrectable,
	}
}

type digestableReport struct {
	PlanID             string             `json:"plan_id"`
	PlanRevision       int64              `json:"plan_revision"`
	TopologyRevision   string             `json:"topology_revision"`
	EvidenceGeneration int64              `json:"evidence_generation"`
	AttributionDigest  string             `json:"attribution_digest"`
	Metric             string             `json:"metric"`
	Reference          Reference          `json:"reference"`
	Buckets            []CorrectionBucket `json:"buckets"`
	Excluded           map[string]string  `json:"excluded"`
	ResidualEffect     float64            `json:"residual_effect"`
	Correctable        int                `json:"correctable"`
	Uncorrectable      int                `json:"uncorrectable"`
}

// collectBaseline gathers the reference service observations for the pinned
// windows. It returns a structural reason rather than an error when the
// baseline itself cannot be trusted, so the caller can emit uncorrectable
// buckets instead of failing the whole revision. There is deliberately no
// alternate service or window to fall back to.
func (c *Corrector) collectBaseline(plan model.Plan, snapshot model.EvidenceSnapshot) (baselineSeries, string) {
	out := baselineSeries{}
	seen := map[string]bool{}
	for _, ev := range snapshot.Events {
		if ev.Kind != model.RequestEvidence || ev.Metric != c.Reference.Metric || ev.ServiceID != c.Reference.ServiceID {
			continue
		}
		// A retry duplicates the same logical request on the baseline series
		// and would double-count the drift estimate.
		if ev.LogicalRequest != "" {
			if seen[ev.LogicalRequest] {
				continue
			}
			seen[ev.LogicalRequest] = true
		}
		if ev.PerturbationID != "" {
			out.perturbationIDs = append(out.perturbationIDs, ev.PerturbationID)
		}
		switch {
		case c.Reference.PreWindow.Contains(ev.EventTime):
			out.pre = append(out.pre, ev.Value)
			out.preIDs = append(out.preIDs, ev.ID)
		case c.Reference.PostWindow.Contains(ev.EventTime):
			out.post = append(out.post, ev.Value)
			out.postIDs = append(out.postIDs, ev.ID)
		}
	}
	out.perturbationIDs = uniqueSorted(out.perturbationIDs)
	// A perturbation receipt on the reference service invalidates it even when
	// the tagged event would otherwise look like ordinary drift.
	if len(out.perturbationIDs) > 0 {
		return out, ReasonBaselinePerturbed
	}
	minimum := c.Reference.minimum()
	if len(out.pre) < minimum || len(out.post) < minimum {
		return out, ReasonBaselineCoverage
	}
	return out, ""
}

func uniqueSorted(in []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(in))
	for _, v := range in {
		if v != "" && !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	sort.Strings(out)
	return out
}

// contaminatedUnits mirrors attribution.Engine.contaminatedUnits so the
// correction buckets exclude exactly the units the owning report excludes.
func contaminatedUnits(plan model.Plan, snapshot model.EvidenceSnapshot) map[string]bool {
	out := map[string]bool{}
	for _, ev := range snapshot.Events {
		if ev.PerturbationID == "" {
			continue
		}
		if len(strings.Split(ev.PerturbationID, ",")) > 1 {
			out[ev.UnitID] = true
		}
	}
	for _, group := range planner.OverlapGroups(plan) {
		for _, ev := range snapshot.Events {
			for _, id := range group {
				if ev.PerturbationID == id {
					out[ev.UnitID] = true
				}
			}
		}
	}
	return out
}
