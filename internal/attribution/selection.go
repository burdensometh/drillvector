package attribution

import (
	"fmt"
	"sort"

	"drillvector/internal/model"
	"drillvector/internal/planner"
	"drillvector/internal/stats"
)

// cellData is one cohort/phase cell: the values fed to the estimator and the
// evidence ids behind them (for the sample manifest).
type cellData struct {
	values []float64
	ids    []string
}

type sampleValues struct {
	tPre, tPost, cPre, cPost cellData
}

// selectSamples applies assignment, unit-contamination, retry-deduplication
// and window rules exactly once, builds the per-stratum clusters consumed by
// estimators, and records the sample manifest. The selection order and reason
// strings preserve the frozen baseline engine.
func selectSamples(plan model.Plan, snapshot model.EvidenceSnapshot, id model.AnalysisIdentity, excludeUnits map[string]string) (*PreparedSample, error) {
	assign := planner.AssignmentMap(plan)
	by := map[string]*sampleValues{}
	excluded := map[string]string{}
	seenLogical := map[string]bool{}
	for _, ev := range snapshot.Events {
		if ev.Kind != model.RequestEvidence || ev.Metric != plan.Metric {
			continue
		}
		a, ok := assign[ev.UnitID]
		if !ok {
			excluded[ev.ID] = "unit is not assigned"
			continue
		}
		if reason, bad := excludeUnits[ev.UnitID]; bad {
			excluded[ev.ID] = reason
			continue
		}
		if id.Exclusions.DeduplicateRetries && ev.LogicalRequest != "" {
			key := ev.UnitID + "\x00" + ev.LogicalRequest
			if seenLogical[key] {
				excluded[ev.ID] = "retry attempt deduplicated"
				continue
			}
			seenLogical[key] = true
		}
		v := by[a.Stratum]
		if v == nil {
			v = &sampleValues{}
			by[a.Stratum] = v
		}
		pre := id.PreWindow.Contains(ev.EventTime)
		post := id.PostWindow.Contains(ev.EventTime)
		if !pre && !post {
			continue
		}
		switch {
		case a.Cohort == model.Treatment && pre:
			v.tPre.values = append(v.tPre.values, ev.Value)
			v.tPre.ids = append(v.tPre.ids, ev.ID)
		case a.Cohort == model.Treatment && post:
			v.tPost.values = append(v.tPost.values, ev.Value)
			v.tPost.ids = append(v.tPost.ids, ev.ID)
		case a.Cohort == model.Control && pre:
			v.cPre.values = append(v.cPre.values, ev.Value)
			v.cPre.ids = append(v.cPre.ids, ev.ID)
		case a.Cohort == model.Control && post:
			v.cPost.values = append(v.cPost.values, ev.Value)
			v.cPost.ids = append(v.cPost.ids, ev.ID)
		}
	}

	keys := make([]string, 0, len(by))
	for k := range by {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	clusters := make([]stats.Cluster, 0, len(keys))
	buckets := make([]model.Bucket, 0, len(keys))
	manifest := model.SampleManifest{
		ExcludedEvidenceIDs: sortedKeys(excluded),
	}
	included := map[string]bool{}

	addGroup := func(stratum string, cohort model.Cohort, phase string, cell cellData) {
		ids := append([]string(nil), cell.ids...)
		sort.Strings(ids)
		mean := 0.0
		if len(cell.values) > 0 {
			if m, err := stats.Mean(cell.values); err == nil {
				mean = m
			}
		}
		manifest.Groups = append(manifest.Groups, model.SampleGroup{
			Stratum: stratum, Cohort: cohort, Phase: phase,
			Count: len(cell.values), Sum: sum(cell.values), Mean: mean, EvidenceIDs: ids,
		})
		for _, id := range ids {
			included[id] = true
		}
	}

	for _, k := range keys {
		v := by[k]
		b := model.Bucket{
			Stratum:     k,
			WindowStart: id.PostWindow.Start,
			WindowEnd:   id.PostWindow.End,
			TreatmentN:  len(v.tPost.values),
			ControlN:    len(v.cPost.values),
		}
		addGroup(k, model.Treatment, "pre", v.tPre)
		addGroup(k, model.Treatment, "post", v.tPost)
		addGroup(k, model.Control, "pre", v.cPre)
		addGroup(k, model.Control, "post", v.cPost)

		if len(v.tPre.values) < id.Exclusions.MinimumPerCohort ||
			len(v.tPost.values) < id.Exclusions.MinimumPerCohort ||
			len(v.cPre.values) < id.Exclusions.MinimumPerCohort ||
			len(v.cPost.values) < id.Exclusions.MinimumPerCohort {
			b.Contaminated = true
			b.Reason = "insufficient paired observations"
			buckets = append(buckets, b)
			manifest.RejectedStrata = append(manifest.RejectedStrata, k)
			continue
		}
		b.TreatmentPre, _ = stats.Mean(v.tPre.values)
		b.ControlPre, _ = stats.Mean(v.cPre.values)
		b.TreatmentSum = sum(v.tPost.values)
		b.ControlSum = sum(v.cPost.values)
		clusters = append(clusters, stats.Cluster{
			ID: k, TPre: v.tPre.values, TPost: v.tPost.values,
			CPre: v.cPre.values, CPost: v.cPost.values,
			Weight: float64(len(v.tPost.values) + len(v.cPost.values)),
		})
		buckets = append(buckets, b)
		manifest.CompleteStrata = append(manifest.CompleteStrata, k)
	}

	manifest.IncludedEvidenceIDs = make([]string, 0, len(included))
	for id := range included {
		manifest.IncludedEvidenceIDs = append(manifest.IncludedEvidenceIDs, id)
	}
	sort.Strings(manifest.IncludedEvidenceIDs)
	sort.Strings(manifest.CompleteStrata)
	sort.Strings(manifest.RejectedStrata)
	if err := manifest.ComputeFingerprint(); err != nil {
		return nil, err
	}

	if len(clusters) < 2 {
		return nil, fmt.Errorf("only %d complete strata; need at least two", len(clusters))
	}
	return &PreparedSample{Clusters: clusters, Buckets: buckets, Excluded: excluded, Manifest: manifest}, nil
}

func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
