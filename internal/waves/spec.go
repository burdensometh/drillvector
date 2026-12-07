package waves

import (
	"fmt"
	"sort"

	"drillvector/internal/model"
)

// NewBookFromSpecs materializes declarative wave specs as an immutable fact
// book. Facts are emitted in spec order (specs are sorted by Index first) with
// a single source and per-source sequence positions, so the resulting book is
// deterministic. It is the convenient entry point for operators and tests that
// describe a rollout rather than appending lifecycle facts individually.
func NewBookFromSpecs(specs []Spec, source string) (*Book, error) {
	if source == "" {
		source = "wave-controller"
	}
	ordered := append([]Spec(nil), specs...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].Index != ordered[j].Index {
			return ordered[i].Index < ordered[j].Index
		}
		if ordered[i].ActualStart != ordered[j].ActualStart {
			return ordered[i].ActualStart < ordered[j].ActualStart
		}
		return ordered[i].ID < ordered[j].ID
	})
	b := NewBook()
	seq := uint64(0)
	for _, s := range ordered {
		if s.ID == "" {
			return nil, fmt.Errorf("wave spec id is required")
		}
		if s.ServiceID == "" {
			return nil, fmt.Errorf("wave %s has no service", s.ID)
		}
		if len(s.Units) == 0 {
			return nil, fmt.Errorf("wave %s must declare units", s.ID)
		}
		kind := s.Kind
		if kind == "" {
			kind = model.Latency
		}
		decl := Fact{
			ID:             "fact-" + s.ID + "-declared",
			Source:         source,
			Type:           FactDeclared,
			WaveID:         s.ID,
			Index:          s.Index,
			ServiceID:      s.ServiceID,
			PerturbationID: s.PerturbationID,
			Kind:           kind,
			Magnitude:      s.Magnitude,
			EventTime:      orZero(s.PlannedStart, s.ActualStart),
			Units:          sortedStrings(s.Units),
			PlannedStart:   s.PlannedStart,
			PlannedEnd:     s.PlannedEnd,
			Attributes:     map[string]string{"wave_id": s.ID},
		}
		seq++
		decl.Sequence = seq
		if _, err := b.Append(decl); err != nil {
			return nil, err
		}
		if s.ActualStart > 0 {
			seq++
			start := Fact{
				ID:             "fact-" + s.ID + "-started",
				Source:         source,
				Sequence:       seq,
				Type:           FactStarted,
				WaveID:         s.ID,
				Index:          s.Index,
				ServiceID:      s.ServiceID,
				PerturbationID: s.PerturbationID,
				Kind:           kind,
				Magnitude:      s.Magnitude,
				EventTime:      s.ActualStart,
				PlannedStart:   s.PlannedStart,
				PlannedEnd:     s.PlannedEnd,
				Attributes:     map[string]string{"wave_id": s.ID},
			}
			if _, err := b.Append(start); err != nil {
				return nil, err
			}
		}
		if s.ActualEnd > 0 {
			seq++
			ftype := FactEnded
			fid := "fact-" + s.ID + "-ended"
			if s.Aborted {
				ftype = FactAborted
				fid = "fact-" + s.ID + "-aborted"
			}
			executed := s.ExecutedUnits
			if len(executed) == 0 {
				executed = s.Units
			}
			term := Fact{
				ID:             fid,
				Source:         source,
				Sequence:       seq,
				Type:           ftype,
				WaveID:         s.ID,
				Index:          s.Index,
				ServiceID:      s.ServiceID,
				PerturbationID: s.PerturbationID,
				Kind:           kind,
				Magnitude:      s.Magnitude,
				EventTime:      s.ActualEnd,
				Units:          sortedStrings(executed),
				PlannedStart:   s.PlannedStart,
				PlannedEnd:     s.PlannedEnd,
				Reason:         s.Reason,
				Attributes:     map[string]string{"wave_id": s.ID},
			}
			if _, err := b.Append(term); err != nil {
				return nil, err
			}
		}
	}
	return b, nil
}

func orZero(a, b int64) int64 {
	if a > 0 {
		return a
	}
	return b
}
