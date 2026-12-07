package scenario

import (
	"fmt"

	"drillvector/internal/model"
	"drillvector/internal/planner"
	"drillvector/internal/scheduler"
	"drillvector/internal/topology"
	"drillvector/internal/waves"
)

// WaveDrill is a deterministic gradual-rollout scenario: twenty processing
// units of the payment service across two zones, four waves. Waves A-C roll
// out four units each (two per zone) and run bounded intervals; wave D is
// declared on four units but aborted after only two (one per zone) executed.
// Four units are permanent controls and the two units the abort never reached
// remain control candidates for wave D.
type WaveDrill struct {
	Graph        *topology.Graph
	Plan         model.Plan
	Book         *waves.Book
	Specs        []waves.Spec
	Rollouts     []scheduler.WaveRollout
	Profiles     map[string]scheduler.Profile
	Start        int64
	Ticks        int
	Units        []planner.Unit
	ControlUnits []string
}

// WaveTiming holds the relative-second timeline of the drill.
const (
	WaveTickCount = 320
	wavePreDur    = 30 * Second
	wavePostDur   = 40 * Second
)

// BuildWaveDrill constructs the immutable wave fact book, the pinned plan and
// the wave simulator rollouts for the gradual perturbation drill.
func BuildWaveDrill(start int64) (WaveDrill, error) {
	services := []model.Service{
		{ID: "edge", Zone: "global", Class: "gateway", Capacity: 5000, Labels: map[string]string{"tier": "entry"}},
		{ID: "checkout", Zone: "zone-a", Class: "api", Capacity: 2000, Labels: map[string]string{"tier": "frontend"}},
		{ID: "catalog", Zone: "zone-a", Class: "api", Capacity: 2500, Labels: map[string]string{"tier": "backend"}},
		{ID: "payment", Zone: "zone-b", Class: "api", Capacity: 1200, Labels: map[string]string{"tier": "backend"}},
		{ID: "ledger", Zone: "zone-b", Class: "database", Capacity: 900, Labels: map[string]string{"tier": "state"}},
		{ID: "notify", Zone: "zone-c", Class: "worker", Capacity: 1800, Labels: map[string]string{"tier": "async"}},
	}
	edges := []model.Dependency{
		{From: "edge", To: "checkout", Weight: .92, SampleSize: 10000, ObservedAt: start - Second},
		{From: "checkout", To: "catalog", Weight: .55, SampleSize: 8000, ObservedAt: start - Second},
		{From: "checkout", To: "payment", Weight: .40, SampleSize: 8000, ObservedAt: start - Second},
		{From: "payment", To: "ledger", Weight: .65, SampleSize: 6000, ObservedAt: start - Second},
		{From: "payment", To: "notify", Weight: .25, SampleSize: 6000, ObservedAt: start - Second},
		{From: "catalog", To: "ledger", Weight: .08, SampleSize: 7000, ObservedAt: start - Second},
	}
	g, err := topology.New(services, edges, start-Second)
	if err != nil {
		return WaveDrill{}, err
	}
	if err := g.ValidateTraffic(); err != nil {
		return WaveDrill{}, err
	}

	// Twenty payment units: zones z0/z1, ten numbered slots each.
	var units []planner.Unit
	for z := 0; z < 2; z++ {
		for n := 0; n < 10; n++ {
			units = append(units, planner.Unit{
				ID:        waveUnit(z, n),
				ServiceID: "payment",
				Zone:      fmt.Sprintf("z%d", z),
				Class:     "standard",
				Labels:    map[string]string{"slot": fmt.Sprintf("%d", n)},
			})
		}
	}
	zoneUnits := func(ns ...int) []string {
		var out []string
		for z := 0; z < 2; z++ {
			for _, n := range ns {
				out = append(out, waveUnit(z, n))
			}
		}
		return out
	}
	waveA := zoneUnits(0, 1)
	waveB := zoneUnits(2, 3)
	waveC := zoneUnits(4, 5)
	waveDDeclared := zoneUnits(6, 7)
	waveDExecuted := zoneUnits(6) // abort reached only the first slot per zone
	permanent := zoneUnits(8, 9)
	// Units that emit baseline traffic but are never executed by a wave:
	// the slot-7 units the D abort never reached plus permanent controls.
	baselineOnly := append(zoneUnits(7), permanent...)

	mkSpec := func(id string, index int, declared []string, startRel, endRel int64, aborted bool, executed []string, reason string) waves.Spec {
		return waves.Spec{
			ID:             id,
			Index:          index,
			ServiceID:      "payment",
			PerturbationID: id + "-payment-delay",
			Kind:           model.Latency,
			Magnitude:      35,
			Units:          declared,
			ExecutedUnits:  executed,
			PlannedStart:   start + startRel,
			PlannedEnd:     start + endRel,
			ActualStart:    start + startRel,
			ActualEnd:      start + endRel,
			Aborted:        aborted,
			Reason:         reason,
			Source:         "wave-controller-drill",
		}
	}
	specs := []waves.Spec{
		mkSpec("wave-a", 1, waveA, 60*Second, 120*Second, false, nil, ""),
		mkSpec("wave-b", 2, waveB, 130*Second, 190*Second, false, nil, ""),
		mkSpec("wave-c", 3, waveC, 200*Second, 260*Second, false, nil, ""),
		mkSpec("wave-d", 4, waveDDeclared, 270*Second, 330*Second, true, waveDExecuted, "operator aborted partial rollout after one unit per zone activated"),
	}
	// Wave D was aborted at +282s, twelve seconds after its actual start and
	// well before its planned +330s end. The abort fact and the simulator
	// rollout must both use this executed boundary, not the planned end.
	specs[3].ActualEnd = start + 282*Second
	book, err := waves.NewBookFromSpecs(specs, "wave-controller-drill")
	if err != nil {
		return WaveDrill{}, err
	}

	draft := planner.Draft{
		ID: "payment-wave-rollout-drill", TopologyRevision: g.Revision(), Seed: 4242,
		Start: start, End: start + 360*Second, Metric: "latency_ms",
		Units: units, TreatmentFraction: .5,
	}
	plan, err := planner.Build(draft, g, start-2*Second)
	if err != nil {
		return WaveDrill{}, err
	}

	rollouts := make([]scheduler.WaveRollout, 0, len(specs))
	for _, s := range specs {
		exec := s.ExecutedUnits
		if len(exec) == 0 {
			exec = s.Units
		}
		rollouts = append(rollouts, scheduler.WaveRollout{
			WaveID:       s.ID,
			Perturbation: model.Perturbation{ID: s.PerturbationID, ServiceID: s.ServiceID, Kind: s.Kind, Magnitude: s.Magnitude, Start: s.ActualStart, End: s.ActualEnd},
			Units:        exec,
		})
	}
	profiles := map[string]scheduler.Profile{
		"edge":     {BaseLatencyMS: 8, JitterMS: 1, ErrorRate: .001, RequestsPerTick: 3},
		"checkout": {BaseLatencyMS: 20, JitterMS: 2, ErrorRate: .002, RequestsPerTick: 3},
		"catalog":  {BaseLatencyMS: 12, JitterMS: 1, ErrorRate: .001, RequestsPerTick: 3},
		"payment":  {BaseLatencyMS: 28, JitterMS: 3, ErrorRate: .004, RequestsPerTick: 3},
		"ledger":   {BaseLatencyMS: 10, JitterMS: 1, ErrorRate: .001, RequestsPerTick: 3},
		"notify":   {BaseLatencyMS: 5, JitterMS: 1, ErrorRate: .002, RequestsPerTick: 3},
	}
	return WaveDrill{
		Graph: g, Plan: plan, Book: book, Specs: specs, Rollouts: rollouts,
		Profiles: profiles, Start: start, Ticks: WaveTickCount, Units: units, ControlUnits: baselineOnly,
	}, nil
}

func waveUnit(zone, slot int) string {
	return fmt.Sprintf("payment-z%d-%d", zone, slot)
}

// WaveAnalysisOptions returns the deterministic options used by the demo and
// the acceptance-style integration test.
func WaveAnalysisOptions(iterations int) waves.Options {
	return waves.Options{
		PreDuration:         wavePreDur,
		PostDuration:        wavePostDur,
		Confidence:          .95,
		BootstrapIterations: iterations,
		Seed:                7,
		DeduplicateRetries:  true,
		MinimumPerCohort:    2,
	}
}
