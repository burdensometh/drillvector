package attribution_test

import (
	"reflect"
	"sort"
	"testing"

	"drillvector/internal/attribution"
	"drillvector/internal/model"
	"drillvector/internal/planner"
	"drillvector/internal/topology"
)

const dvChainBase int64 = 1_700_000_000_000_000_000

// dvChainDraft builds the A-B-C chained schedule used by the attribution
// regressions. A [+100,+200), B [+150,+300), C [+240,+400) relative to base.
func dvChainDraft(order []string, id string) planner.Draft {
	offsets := map[string][2]int64{
		"A": {100, 200},
		"B": {150, 300},
		"C": {240, 400},
	}
	ps := make([]model.Perturbation, 0, len(order))
	for _, pid := range order {
		o := offsets[pid]
		ps = append(ps, model.Perturbation{
			ID: pid, ServiceID: "svc", Kind: model.Latency, Magnitude: 30,
			Start: dvChainBase + o[0], End: dvChainBase + o[1],
		})
	}
	var units []planner.Unit
	for _, zone := range []string{"z0", "z1"} {
		for n := 0; n < 4; n++ {
			units = append(units, planner.Unit{
				ID: "svc-" + zone + "-" + string(rune('0'+n)), ServiceID: "svc", Zone: zone, Class: "standard",
			})
		}
	}
	return planner.Draft{
		ID: id, TopologyRevision: "", Seed: 717,
		Start: dvChainBase, End: dvChainBase + 500,
		Metric: "latency_ms", Units: units, TreatmentFraction: .5,
		Perturbations: ps,
	}
}

func dvChainGraph(t *testing.T) *topology.Graph {
	t.Helper()
	g, err := topology.New(
		[]model.Service{
			{ID: "svc", Zone: "z", Class: "standard", Capacity: 100},
			{ID: "db", Zone: "z", Class: "database", Capacity: 100},
		},
		[]model.Dependency{{From: "svc", To: "db", Weight: .2, SampleSize: 10, ObservedAt: dvChainBase - 1}},
		dvChainBase-1,
	)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func dvBuildChainPlan(t *testing.T, g *topology.Graph, order []string) model.Plan {
	t.Helper()
	d := dvChainDraft(order, "dv-chain")
	d.TopologyRevision = g.Revision()
	p, err := planner.Build(d, g, dvChainBase-2)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// dvEvidenceBuilder collects valid request evidence for every assigned unit.
type dvEvidenceBuilder struct {
	events   []model.Evidence
	seq      uint64
	hitUnits map[string][]string
}

func (b *dvEvidenceBuilder) add(unitID string, at int64, value float64, pid, id string) string {
	b.seq++
	b.events = append(b.events, model.Evidence{
		ID: id, Source: "sim-svc", Sequence: b.seq, ObservedAt: at, EventTime: at,
		Kind: model.RequestEvidence, ServiceID: "svc", UnitID: unitID,
		LogicalRequest: id, Attempt: 1, Metric: "latency_ms", Value: value, Success: true,
		PerturbationID: pid,
	})
	return id
}

// dvAddBaselineEvidence gives every unit two pre and two post observations at
// times outside every overlap segment.
func (b *dvEvidenceBuilder) addBaseline(plan model.Plan) {
	for _, a := range plan.Assignments {
		b.add(a.UnitID, dvChainBase+10, 10, "", "ev-pre-1-"+a.UnitID)
		b.add(a.UnitID, dvChainBase+20, 11, "", "ev-pre-2-"+a.UnitID)
		b.add(a.UnitID, dvChainBase+420, 20, "", "ev-post-1-"+a.UnitID)
		b.add(a.UnitID, dvChainBase+430, 21, "", "ev-post-2-"+a.UnitID)
	}
}

func dvChainOptions() attribution.Options {
	return attribution.Options{
		PreWindow:           model.Window{Start: dvChainBase, End: dvChainBase + 100},
		PostWindow:          model.Window{Start: dvChainBase + 100, End: dvChainBase + 500},
		Confidence:          .95,
		BootstrapIterations: 200,
		Seed:                4242,
		ExcludeOverlap:      true,
		DeduplicateRetries:  false,
		MinimumPerCohort:    1,
	}
}

// dvSignature is the deterministic analytic part of an attribution result;
// CreatedAt/Digest intentionally vary across calls.
type dvSignature struct {
	Estimate float64
	Lower    float64
	Upper    float64
	Excluded map[string]string
	Buckets  []model.Bucket
}

func dvSign(a model.Attribution) dvSignature {
	return dvSignature{Estimate: a.Interval.Estimate, Lower: a.Interval.Lower, Upper: a.Interval.Upper, Excluded: a.Excluded, Buckets: a.Buckets}
}

func dvControlInStratum(plan model.Plan, stratum string) string {
	for _, a := range plan.Assignments {
		if a.Stratum == stratum && a.Cohort == model.Control {
			return a.UnitID
		}
	}
	return ""
}

// TestDVAttributionChainControlHitsBCWindow verifies the reported bug: in an
// A-B-C chain the B∩C segment must exclude a control unit whose evidence lands
// there and names C, and the result must be invariant to perturbation order
// and stable on recomputation of the same revision.
func TestDVAttributionChainControlHitsBCWindow(t *testing.T) {
	g := dvChainGraph(t)
	plan := dvBuildChainPlan(t, g, []string{"A", "B", "C"})
	hitUnit := dvControlInStratum(plan, "svc/z0/standard")
	if hitUnit == "" {
		t.Fatal("no control unit in svc/z0/standard")
	}
	cleanControl := ""
	for _, a := range plan.Assignments {
		if a.Stratum == "svc/z0/standard" && a.Cohort == model.Control && a.UnitID != hitUnit {
			cleanControl = a.UnitID
		}
	}
	if cleanControl == "" {
		t.Fatal("expected a second control unit in z0")
	}

	builder := &dvEvidenceBuilder{hitUnits: map[string][]string{}}
	builder.addBaseline(plan)
	// The decisive row: a control-unit observation inside the real B∩C
	// segment [base+240, base+300), attributed to the transitive-tail C.
	hitID := builder.add(hitUnit, dvChainBase+270, 999, "C", "dv-hit-bc-control")
	builder.hitUnits[hitUnit] = []string{hitID}
	// Track every row belonging to the hit unit: unit-level exclusion drops all.
	for _, e := range builder.events {
		if e.UnitID == hitUnit {
			builder.hitUnits[hitUnit] = append(builder.hitUnits[hitUnit], e.ID)
		}
	}
	snap := model.EvidenceSnapshot{Generation: 1, Events: builder.events}

	engine := &attribution.Engine{Graph: g}
	opts := dvChainOptions()
	result, err := engine.Analyze(plan, snap, opts)
	if err != nil {
		t.Fatal(err)
	}
	const overlapReason = "unit was exposed to overlapping perturbations"
	if got := result.Excluded[hitID]; got != overlapReason {
		t.Fatalf("hit event %s excluded as %q (map=%#v); want %q", hitID, got, result.Excluded, overlapReason)
	}
	for _, id := range builder.hitUnits[hitUnit] {
		if result.Excluded[id] != overlapReason {
			t.Fatalf("hit unit row %s not excluded with overlap reason: %#v", id, result.Excluded)
		}
	}
	// The z0 bucket keeps only the clean control's two post observations.
	var z0 *model.Bucket
	for i := range result.Buckets {
		if result.Buckets[i].Stratum == "svc/z0/standard" {
			z0 = &result.Buckets[i]
		}
	}
	if z0 == nil {
		t.Fatalf("missing z0 bucket: %#v", result.Buckets)
	}
	if z0.ControlN != 2 {
		t.Fatalf("z0 ControlN=%d want 2 (clean control post rows only); bucket=%#v", z0.ControlN, z0)
	}
	if z0.Contaminated {
		t.Fatalf("z0 bucket marked contaminated due to insufficient data: %s", z0.Reason)
	}
	if len(result.Buckets) != 2 {
		t.Fatalf("buckets=%d want 2: %#v", len(result.Buckets), result.Buckets)
	}

	// Recomputing the same pinned revision/evidence/options is deterministic.
	again, err := engine.Analyze(plan, snap, opts)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(dvSign(result), dvSign(again)) {
		t.Fatalf("recompute changed analytic result:\nfirst=%#v\nagain=%#v", dvSign(result), dvSign(again))
	}

	// Plan order must not change the outcome.
	reordered := dvBuildChainPlan(t, g, []string{"C", "A", "B"})
	if reordered.Revision != plan.Revision || reordered.TopologyRevision != plan.TopologyRevision {
		t.Fatalf("reordered plan pins different revision: %d/%s vs %d/%s",
			reordered.Revision, reordered.TopologyRevision, plan.Revision, plan.TopologyRevision)
	}
	reorderedResult, err := engine.Analyze(reordered, snap, opts)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(dvSign(result), dvSign(reorderedResult)) {
		t.Fatalf("plan order changed attribution:\nordered=%#v\nreordered=%#v", dvSign(result), dvSign(reorderedResult))
	}

	// With the exclusion switch off, the same evidence is analyzed normally.
	optsOff := opts
	optsOff.ExcludeOverlap = false
	off, err := engine.Analyze(plan, snap, optsOff)
	if err != nil {
		t.Fatal(err)
	}
	if len(off.Excluded) != 0 {
		t.Fatalf("ExcludeOverlap=false still excluded rows: %#v", off.Excluded)
	}
}

// TestDVAttributionOnlyRealSegmentsTriggerExclusion checks the window-precision
// invariants at the attribution layer: a C row in C-only time and a row at a
// touching boundary must not exclude the control unit.
func TestDVAttributionOnlyRealSegmentsTriggerExclusion(t *testing.T) {
	g := dvChainGraph(t)
	pre := model.Window{Start: dvChainBase, End: dvChainBase + 100}
	post := model.Window{Start: dvChainBase + 100, End: dvChainBase + 500}

	cases := []struct {
		name        string
		order       []string
		windows     map[string][2]int64 // offsets relative to base
		hitAt       int64
		hitPID      string
		wantExclude bool
	}{
		{
			name:        "chain tail solo segment is not overlap",
			order:       []string{"A", "B", "C"},
			windows:     map[string][2]int64{"A": {100, 200}, "B": {150, 300}, "C": {240, 400}},
			hitAt:       dvChainBase + 350, // inside C only [300,400)
			hitPID:      "C",
			wantExclude: false,
		},
		{
			name:        "boundary touching B/C is not overlap",
			order:       []string{"A", "B", "C"},
			windows:     map[string][2]int64{"A": {100, 200}, "B": {150, 300}, "C": {300, 400}},
			hitAt:       dvChainBase + 300, // B ends and C starts at 300
			hitPID:      "C",
			wantExclude: false,
		},
		{
			name:        "half-open start of B/C segment counts",
			order:       []string{"A", "B", "C"},
			windows:     map[string][2]int64{"A": {100, 200}, "B": {150, 300}, "C": {240, 400}},
			hitAt:       dvChainBase + 240, // C starts inside active B
			hitPID:      "C",
			wantExclude: true,
		},
		{
			name:        "half-open end of B/C segment does not count",
			order:       []string{"A", "B", "C"},
			windows:     map[string][2]int64{"A": {100, 200}, "B": {150, 300}, "C": {240, 400}},
			hitAt:       dvChainBase + 300, // B∩C cell [240,300) excludes 300
			hitPID:      "B",
			wantExclude: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := dvChainDraft(tc.order, "dv-precision-"+tc.name)
			d.TopologyRevision = g.Revision()
			d.Perturbations = nil
			for _, pid := range tc.order {
				o := tc.windows[pid]
				d.Perturbations = append(d.Perturbations, model.Perturbation{
					ID: pid, ServiceID: "svc", Kind: model.Latency, Magnitude: 30,
					Start: dvChainBase + o[0], End: dvChainBase + o[1],
				})
			}
			plan, err := planner.Build(d, g, dvChainBase-2)
			if err != nil {
				t.Fatal(err)
			}
			hitUnit := dvControlInStratum(plan, "svc/z0/standard")
			if hitUnit == "" {
				t.Fatal("no control unit")
			}
			builder := &dvEvidenceBuilder{}
			builder.addBaseline(plan)
			hitID := builder.add(hitUnit, tc.hitAt, 999, tc.hitPID, "dv-precision-hit")
			snap := model.EvidenceSnapshot{Generation: 1, Events: builder.events}
			opts := dvChainOptions()
			opts.PreWindow = pre
			opts.PostWindow = post
			res, err := (&attribution.Engine{Graph: g}).Analyze(plan, snap, opts)
			if err != nil {
				t.Fatal(err)
			}
			excluded := res.Excluded[hitID] != ""
			if excluded != tc.wantExclude {
				t.Fatalf("hit excluded=%v want %v; Excluded=%#v", excluded, tc.wantExclude, res.Excluded)
			}
			if !tc.wantExclude && len(res.Excluded) != 0 {
				t.Fatalf("unexpected exclusions for precision case: %#v", res.Excluded)
			}
		})
	}
}

// TestDVAttributionCommaTaggedRowAlwaysContaminates is the legacy direct
// multi-perturbation signal and must keep working.
func TestDVAttributionCommaTaggedRowAlwaysContaminates(t *testing.T) {
	g := dvChainGraph(t)
	plan := dvBuildChainPlan(t, g, []string{"A", "B", "C"})
	hitUnit := dvControlInStratum(plan, "svc/z1/standard")
	builder := &dvEvidenceBuilder{}
	builder.addBaseline(plan)
	hitID := builder.add(hitUnit, dvChainBase+500, 999, "A,C", "dv-comma-hit") // outside any segment/time window
	snap := model.EvidenceSnapshot{Generation: 1, Events: builder.events}
	res, err := (&attribution.Engine{Graph: g}).Analyze(plan, snap, dvChainOptions())
	if err != nil {
		t.Fatal(err)
	}
	if res.Excluded[hitID] != "unit was exposed to overlapping perturbations" {
		t.Fatalf("comma row not excluded: %#v", res.Excluded)
	}
}

// TestDVEvidenceOrderIndependence ensures snapshot event ordering does not
// change the analytic result (snapshots are normally sorted, but the engine
// must not depend on slice order).
func TestDVAttributionEventOrderIndependence(t *testing.T) {
	g := dvChainGraph(t)
	plan := dvBuildChainPlan(t, g, []string{"A", "B", "C"})
	hitUnit := dvControlInStratum(plan, "svc/z0/standard")
	builder := &dvEvidenceBuilder{}
	builder.addBaseline(plan)
	builder.add(hitUnit, dvChainBase+270, 999, "C", "dv-order-hit")
	opts := dvChainOptions()
	engine := &attribution.Engine{Graph: g}
	r1, err := engine.Analyze(plan, model.EvidenceSnapshot{Generation: 1, Events: builder.events}, opts)
	if err != nil {
		t.Fatal(err)
	}
	reversed := append([]model.Evidence(nil), builder.events...)
	sort.SliceStable(reversed, func(i, j int) bool { return reversed[i].ID > reversed[j].ID })
	r2, err := engine.Analyze(plan, model.EvidenceSnapshot{Generation: 1, Events: reversed}, opts)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(dvSign(r1), dvSign(r2)) {
		t.Fatalf("event ordering changed result:\n%#v\n%#v", dvSign(r1), dvSign(r2))
	}
}
