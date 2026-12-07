package waves

import (
	"fmt"
	"sort"

	"drillvector/internal/model"
)

// activation is the earliest evidence record proving a wave perturbation was
// active on a unit.
type activation struct {
	evidenceID string
	at         int64
	unitID     string
}

// Resolve reconstructs the ordered wave timeline from immutable wave facts and
// the pinned evidence snapshot. It never mutates its inputs. Actual start/end
// are anchored to lifecycle facts where present and otherwise to the earliest
// / latest perturbation-bearing evidence, so every reported boundary can be
// traced back to immutable record ids.
func Resolve(book BookSnapshot, evidence model.EvidenceSnapshot) ([]Wave, error) {
	groups := map[string][]Fact{}
	for _, f := range book.Facts {
		groups[f.WaveID] = append(groups[f.WaveID], f)
	}
	// Activation evidence indexed by perturbation id.
	actByPert := map[string][]activation{}
	for _, e := range evidence.Events {
		if e.PerturbationID == "" {
			continue
		}
		if e.Kind != model.RequestEvidence && e.Kind != model.FaultEvidence {
			continue
		}
		actByPert[e.PerturbationID] = append(actByPert[e.PerturbationID], activation{evidenceID: e.ID, at: e.EventTime, unitID: e.UnitID})
	}

	waves := make([]Wave, 0, len(groups))
	for waveID, facts := range groups {
		w := resolveWave(waveID, facts, actByPert)
		waves = append(waves, w)
	}
	return orderWaves(waves), nil
}

func resolveWave(waveID string, facts []Fact, activations map[string][]activation) Wave {
	// Canonical declaration: the declared fact with the smallest canonical
	// ordering key (event time, source sequence). There is normally exactly
	// one; duplicates at the same position are collapsed by the book.
	var decl *Fact
	for i := range facts {
		f := &facts[i]
		if f.Type != FactDeclared {
			continue
		}
		if decl == nil || factOrderKey(f) < factOrderKey(decl) {
			decl = f
		}
	}
	w := Wave{
		ID:           waveID,
		StartAnchors: []Anchor{},
		EndAnchors:   []Anchor{},
		Facts:        sortFacts(facts),
	}
	if decl != nil {
		w.Index = decl.Index
		w.ServiceID = decl.ServiceID
		w.PerturbationID = decl.PerturbationID
		w.Kind = decl.Kind
		w.Magnitude = decl.Magnitude
		w.PlannedStart = decl.PlannedStart
		w.PlannedEnd = decl.PlannedEnd
		w.DeclaredUnits = sortedStrings(decl.Units)
	}
	// Other facts may carry the wave identity fields too; fill gaps.
	for _, f := range facts {
		if w.ServiceID == "" {
			w.ServiceID = f.ServiceID
		}
		if w.PerturbationID == "" {
			w.PerturbationID = f.PerturbationID
		}
		if w.Kind == "" {
			w.Kind = f.Kind
		}
		if w.Magnitude == 0 {
			w.Magnitude = f.Magnitude
		}
		if w.PlannedStart == 0 {
			w.PlannedStart = f.PlannedStart
		}
		if w.PlannedEnd == 0 {
			w.PlannedEnd = f.PlannedEnd
		}
		if w.Index == 0 {
			w.Index = f.Index
		}
	}

	acts := activations[w.PerturbationID]
	sort.Slice(acts, func(i, j int) bool {
		if acts[i].at != acts[j].at {
			return acts[i].at < acts[j].at
		}
		return acts[i].evidenceID < acts[j].evidenceID
	})

	executed := map[string]bool{}
	// Explicit execution sets on start/terminal facts are immutable operator
	// facts and count even before the data-plane evidence arrives.
	for _, f := range facts {
		switch f.Type {
		case FactStarted, FactEnded, FactAborted:
			for _, u := range f.Units {
				if u != "" {
					executed[u] = true
				}
			}
		case FactUnitStarted:
			if f.UnitID != "" {
				executed[f.UnitID] = true
			}
		}
	}
	// Data-plane activation proof.
	for _, a := range acts {
		if a.unitID != "" {
			executed[a.unitID] = true
		}
	}
	w.ExecutedUnits = sortedKeys(executed)
	for _, u := range w.DeclaredUnits {
		if !executed[u] {
			w.NotExecutedUnits = append(w.NotExecutedUnits, u)
		}
	}
	w.NotExecutedUnits = sortedStrings(w.NotExecutedUnits)

	// ---- Actual start -------------------------------------------------
	var startFact *Fact
	var unitStarts []Fact
	for i := range facts {
		f := &facts[i]
		switch f.Type {
		case FactStarted:
			if startFact == nil || factOrderKey(f) < factOrderKey(startFact) {
				startFact = f
			}
		case FactUnitStarted:
			unitStarts = append(unitStarts, *f)
		}
	}
	earliestAct := int64(0)
	earliestActID := ""
	earliestActUnit := ""
	if len(acts) > 0 {
		earliestAct = acts[0].at
		earliestActID = acts[0].evidenceID
		earliestActUnit = acts[0].unitID
	}
	switch {
	case startFact != nil:
		w.ActualStart = startFact.EventTime
		w.StartBasis = "wave_started_fact"
		w.StartAnchors = append(w.StartAnchors, Anchor{Kind: "wave_fact", ID: startFact.ID, At: startFact.EventTime, Basis: "immutable wave_started fact records the actual start"})
		appendFactEvidenceAnchors(&w.StartAnchors, startFact, "start fact references evidence")
		if earliestActID != "" && earliestAct >= w.ActualStart-factSlack && earliestAct <= w.ActualStart+factSlack {
			w.StartAnchors = append(w.StartAnchors, Anchor{Kind: "activation_evidence", ID: earliestActID, At: earliestAct, UnitID: earliestActUnit, Basis: "earliest perturbation-bearing request/fault record corroborates the start"})
		} else if earliestActID != "" {
			// Keep the earliest activation as a corroborating anchor even when
			// clocks differ; the fact remains the authoritative boundary.
			w.StartAnchors = append(w.StartAnchors, Anchor{Kind: "activation_evidence", ID: earliestActID, At: earliestAct, UnitID: earliestActUnit, Basis: "earliest perturbation-bearing record for the wave"})
		}
	case len(unitStarts) > 0:
		sort.Slice(unitStarts, func(i, j int) bool { return unitStarts[i].EventTime < unitStarts[j].EventTime })
		us := unitStarts[0]
		w.ActualStart = us.EventTime
		w.StartBasis = "unit_started_fact"
		w.StartAnchors = append(w.StartAnchors, Anchor{Kind: "wave_fact", ID: us.ID, At: us.EventTime, UnitID: us.UnitID, Basis: "earliest immutable unit_started fact"})
		if earliestActID != "" {
			w.StartAnchors = append(w.StartAnchors, Anchor{Kind: "activation_evidence", ID: earliestActID, At: earliestAct, UnitID: earliestActUnit, Basis: "earliest perturbation-bearing record"})
		}
	case earliestActID != "":
		w.ActualStart = earliestAct
		w.StartBasis = "earliest_activation_evidence"
		w.StartAnchors = append(w.StartAnchors, Anchor{Kind: "activation_evidence", ID: earliestActID, At: earliestAct, UnitID: earliestActUnit, Basis: "no start fact; earliest perturbation-bearing evidence establishes actual start"})
	default:
		w.StartBasis = "not_observed"
	}

	// ---- Terminal boundary (end / abort) ------------------------------
	var abortFact *Fact
	var endFact *Fact
	for i := range facts {
		f := &facts[i]
		switch f.Type {
		case FactAborted:
			if abortFact == nil || factOrderKey(f) > factOrderKey(abortFact) {
				// Latest appended/canonical abort wins if duplicates exist.
				abortFact = f
			}
		case FactEnded:
			if endFact == nil || factOrderKey(f) > factOrderKey(endFact) {
				endFact = f
			}
		}
	}
	latestAct := int64(0)
	latestActID := ""
	latestActUnit := ""
	if len(acts) > 0 {
		last := acts[len(acts)-1]
		latestAct = last.at
		latestActID = last.evidenceID
		latestActUnit = last.unitID
	}
	switch {
	case abortFact != nil:
		w.Status = StatusAborted
		w.ActualEnd = abortFact.EventTime
		w.AbortReason = abortFact.Reason
		w.EndBasis = "wave_aborted_fact"
		w.EndAnchors = append(w.EndAnchors, Anchor{Kind: "wave_fact", ID: abortFact.ID, At: abortFact.EventTime, Basis: "immutable wave_aborted fact preserves the abort boundary and executed facts"})
		appendFactEvidenceAnchors(&w.EndAnchors, abortFact, "abort fact references evidence")
		if latestActID != "" {
			w.EndAnchors = append(w.EndAnchors, Anchor{Kind: "terminal_evidence", ID: latestActID, At: latestAct, UnitID: latestActUnit, Basis: "last perturbation-bearing record before/around the abort"})
		}
	case endFact != nil:
		w.Status = StatusCompleted
		w.ActualEnd = endFact.EventTime
		w.EndBasis = "wave_ended_fact"
		w.EndAnchors = append(w.EndAnchors, Anchor{Kind: "wave_fact", ID: endFact.ID, At: endFact.EventTime, Basis: "immutable wave_ended fact records the actual end"})
		appendFactEvidenceAnchors(&w.EndAnchors, endFact, "end fact references evidence")
		if latestActID != "" {
			w.EndAnchors = append(w.EndAnchors, Anchor{Kind: "terminal_evidence", ID: latestActID, At: latestAct, UnitID: latestActUnit, Basis: "last perturbation-bearing record for the wave"})
		}
	case w.ActualStart > 0:
		w.Status = StatusStarted
		w.EndBasis = "ongoing"
	default:
		w.Status = StatusDeclared
		w.EndBasis = "not_started"
	}

	// Collect every evidence id touched by the wave for explainability.
	evSet := map[string]bool{}
	for _, a := range acts {
		evSet[a.evidenceID] = true
	}
	for _, f := range facts {
		for _, id := range f.EvidenceIDs {
			evSet[id] = true
		}
	}
	w.EvidenceIDs = sortedKeys(evSet)
	return w
}

// factSlack allows clock skew between operator facts and data-plane records.
const factSlack = int64(2_000_000_000) // 2 seconds

func appendFactEvidenceAnchors(dst *[]Anchor, f *Fact, basis string) {
	ids := append([]string(nil), f.EvidenceIDs...)
	sort.Strings(ids)
	for _, id := range ids {
		*dst = append(*dst, Anchor{Kind: "wave_fact_evidence", ID: id, At: f.EventTime, Basis: basis})
	}
}

func factOrderKey(f *Fact) string {
	return fmt.Sprintf("%020d|%020d|%s|%020d", f.EventTime, f.RecordedAt, f.Source, f.Sequence)
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
