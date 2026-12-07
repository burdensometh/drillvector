package attribution

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"drillvector/internal/model"
	"drillvector/internal/planner"
	"drillvector/internal/stats"
	"drillvector/internal/topology"
)

type Options struct {
	PreWindow           model.Window
	PostWindow          model.Window
	Confidence          float64
	BootstrapIterations int
	Seed                int64
	ExcludeOverlap      bool
	DeduplicateRetries  bool
	MinimumPerCohort    int
}
type Engine struct{ Graph *topology.Graph }

type values struct{ tPre, tPost, cPre, cPost []float64 }

func (e *Engine) Analyze(plan model.Plan, snapshot model.EvidenceSnapshot, opts Options) (model.Attribution, error) {
	if e.Graph == nil {
		return model.Attribution{}, errors.New("topology is required")
	}
	if plan.TopologyRevision != e.Graph.Revision() {
		return model.Attribution{}, errors.New("plan topology revision mismatch")
	}
	if !opts.PreWindow.Valid() || !opts.PostWindow.Valid() {
		return model.Attribution{}, errors.New("pre and post windows are required")
	}
	if opts.PreWindow.Overlaps(opts.PostWindow) {
		return model.Attribution{}, errors.New("pre and post windows overlap")
	}
	if opts.Confidence == 0 {
		opts.Confidence = .95
	}
	if opts.BootstrapIterations == 0 {
		opts.BootstrapIterations = 1000
	}
	if opts.MinimumPerCohort == 0 {
		opts.MinimumPerCohort = 2
	}
	assign := planner.AssignmentMap(plan)
	by := map[string]*values{}
	excluded := map[string]string{}
	seenLogical := map[string]bool{}
	contaminated := e.contaminatedUnits(plan, snapshot)
	for _, ev := range snapshot.Events {
		if ev.Kind != model.RequestEvidence || ev.Metric != plan.Metric {
			continue
		}
		a, ok := assign[ev.UnitID]
		if !ok {
			excluded[ev.ID] = "unit is not assigned"
			continue
		}
		if contaminated[ev.UnitID] && opts.ExcludeOverlap {
			excluded[ev.ID] = "unit was exposed to overlapping perturbations"
			continue
		}
		if opts.DeduplicateRetries && ev.LogicalRequest != "" {
			key := ev.UnitID + "\x00" + ev.LogicalRequest
			if seenLogical[key] {
				excluded[ev.ID] = "retry attempt deduplicated"
				continue
			}
			seenLogical[key] = true
		}
		v := by[a.Stratum]
		if v == nil {
			v = &values{}
			by[a.Stratum] = v
		}
		pre := opts.PreWindow.Contains(ev.EventTime)
		post := opts.PostWindow.Contains(ev.EventTime)
		if !pre && !post {
			continue
		}
		switch {
		case a.Cohort == model.Treatment && pre:
			v.tPre = append(v.tPre, ev.Value)
		case a.Cohort == model.Treatment && post:
			v.tPost = append(v.tPost, ev.Value)
		case a.Cohort == model.Control && pre:
			v.cPre = append(v.cPre, ev.Value)
		case a.Cohort == model.Control && post:
			v.cPost = append(v.cPost, ev.Value)
		}
	}
	keys := make([]string, 0, len(by))
	for k := range by {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	clusters := make([]stats.Cluster, 0, len(keys))
	buckets := make([]model.Bucket, 0, len(keys))
	for _, k := range keys {
		v := by[k]
		b := model.Bucket{Stratum: k, WindowStart: opts.PostWindow.Start, WindowEnd: opts.PostWindow.End, TreatmentN: len(v.tPost), ControlN: len(v.cPost)}
		if len(v.tPre) < opts.MinimumPerCohort || len(v.tPost) < opts.MinimumPerCohort || len(v.cPre) < opts.MinimumPerCohort || len(v.cPost) < opts.MinimumPerCohort {
			b.Contaminated = true
			b.Reason = "insufficient paired observations"
			buckets = append(buckets, b)
			continue
		}
		b.TreatmentPre, _ = stats.Mean(v.tPre)
		b.ControlPre, _ = stats.Mean(v.cPre)
		b.TreatmentSum = sum(v.tPost)
		b.ControlSum = sum(v.cPost)
		clusters = append(clusters, stats.Cluster{ID: k, TPre: v.tPre, TPost: v.tPost, CPre: v.cPre, CPost: v.cPost, Weight: float64(len(v.tPost) + len(v.cPost))})
		buckets = append(buckets, b)
	}
	if len(clusters) < 2 {
		return model.Attribution{}, fmt.Errorf("only %d complete strata; need at least two", len(clusters))
	}
	estimate, lower, upper, err := stats.ClusterBootstrap(clusters, opts.BootstrapIterations, opts.Seed, opts.Confidence)
	if err != nil {
		return model.Attribution{}, err
	}
	exposure := map[string]float64{}
	for _, p := range plan.Perturbations {
		x, err := e.Graph.Exposure(p.ServiceID, 1e-9, 500)
		if err != nil {
			return model.Attribution{}, err
		}
		for id, v := range x {
			if v > exposure[id] {
				exposure[id] = v
			}
		}
	}
	a := model.Attribution{PlanID: plan.ID, PlanRevision: plan.Revision, TopologyRevision: plan.TopologyRevision, EvidenceGeneration: snapshot.Generation, Metric: plan.Metric, Method: "stratified-difference-in-differences-cluster-bootstrap", Interval: model.Interval{Estimate: estimate, Lower: lower, Upper: upper, Level: opts.Confidence}, Buckets: buckets, Excluded: excluded, Exposure: exposure, CreatedAt: model.NowUnixNano()}
	a.Digest = ""
	a.Digest, _ = model.CanonicalDigest(a)
	return a, nil
}

func (e *Engine) contaminatedUnits(plan model.Plan, snapshot model.EvidenceSnapshot) map[string]bool {
	out := map[string]bool{}
	// Evidence rows that already attribute one request to several
	// perturbations (comma-separated ids) are direct overlap records.
	for _, ev := range snapshot.Events {
		if ev.UnitID == "" || ev.PerturbationID == "" {
			continue
		}
		if len(splitPerturbationIDs(ev.PerturbationID)) > 1 {
			out[ev.UnitID] = true
		}
	}
	// Overlap grouping is transitive (a chained A-B-C schedule is one group),
	// but exclusion is anchored to the exact half-open segments where at least
	// two perturbations are simultaneously active. The chain therefore exposes
	// only A∩B and B∩C; a unit observed in a solo segment or at a touching
	// boundary never hits a real overlap.
	segments := planner.OverlapSegments(plan)
	if len(segments) == 0 {
		return out
	}
	for _, ev := range snapshot.Events {
		if ev.UnitID == "" || out[ev.UnitID] {
			continue
		}
		tags := perturbationTagSet(ev.PerturbationID)
		for _, seg := range segments {
			if !seg.Window.Contains(ev.EventTime) {
				continue
			}
			// A row without perturbation attribution still proves the unit was
			// observed inside a real overlap segment; an attributed row must
			// name a perturbation that is active in that exact segment.
			if len(tags) == 0 || segmentHasTag(seg.IDs, tags) {
				out[ev.UnitID] = true
				break
			}
		}
	}
	return out
}

// splitPerturbationIDs parses the comma-separated perturbation attribution
// carried by an evidence row.
func splitPerturbationIDs(raw string) []string {
	parts := strings.Split(raw, ",")
	ids := make([]string, 0, len(parts))
	for _, part := range parts {
		if id := strings.TrimSpace(part); id != "" {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids
}

func perturbationTagSet(raw string) map[string]bool {
	ids := splitPerturbationIDs(raw)
	tags := make(map[string]bool, len(ids))
	for _, id := range ids {
		tags[id] = true
	}
	return tags
}

func segmentHasTag(segmentIDs []string, tags map[string]bool) bool {
	for _, id := range segmentIDs {
		if tags[id] {
			return true
		}
	}
	return false
}
func sum(v []float64) float64 {
	s := 0.0
	for _, x := range v {
		s += x
	}
	return s
}

func IndependentReference(plan model.Plan, snapshot model.EvidenceSnapshot, pre, post model.Window) (float64, error) {
	assign := planner.AssignmentMap(plan)
	type agg struct{ tp, tq, cp, cq []float64 }
	by := map[string]*agg{}
	logical := map[string]bool{}
	for _, ev := range snapshot.Events {
		if ev.Kind != model.RequestEvidence || ev.Metric != plan.Metric {
			continue
		}
		a, ok := assign[ev.UnitID]
		if !ok {
			continue
		}
		key := ev.UnitID + "\x00" + ev.LogicalRequest
		if ev.LogicalRequest != "" && logical[key] {
			continue
		}
		logical[key] = true
		x := by[a.Stratum]
		if x == nil {
			x = &agg{}
			by[a.Stratum] = x
		}
		if pre.Contains(ev.EventTime) {
			if a.Cohort == model.Treatment {
				x.tp = append(x.tp, ev.Value)
			} else {
				x.cp = append(x.cp, ev.Value)
			}
		} else if post.Contains(ev.EventTime) {
			if a.Cohort == model.Treatment {
				x.tq = append(x.tq, ev.Value)
			} else {
				x.cq = append(x.cq, ev.Value)
			}
		}
	}
	var vals []float64
	for _, x := range by {
		if len(x.tp) == 0 || len(x.tq) == 0 || len(x.cp) == 0 || len(x.cq) == 0 {
			continue
		}
		v, err := stats.DifferenceInDifferences(x.tp, x.tq, x.cp, x.cq)
		if err != nil {
			return 0, err
		}
		vals = append(vals, v)
	}
	if len(vals) == 0 {
		return 0, errors.New("no complete reference strata")
	}
	return stats.Mean(vals)
}

func CompareReference(a model.Attribution, reference, tolerance float64) error {
	if math.Abs(a.Interval.Estimate-reference) > tolerance {
		return fmt.Errorf("estimate %.6f differs from reference %.6f", a.Interval.Estimate, reference)
	}
	if reference < a.Interval.Lower || reference > a.Interval.Upper {
		return fmt.Errorf("reference %.6f lies outside interval [%.6f, %.6f]", reference, a.Interval.Lower, a.Interval.Upper)
	}
	return nil
}
