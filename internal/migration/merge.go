package migration

import (
	"sort"

	"drillvector/internal/model"
)

// lessEvidence is the total deterministic ordering used for a logical
// request merge group. It mirrors the ledger's time-first sort and adds
// Source/Sequence/ID tie-breakers so the canonical choice is stable across
// processes, interleavings and resume runs.
func lessEvidence(a, b model.Evidence) bool {
	if a.EventTime != b.EventTime {
		return a.EventTime < b.EventTime
	}
	if a.ObservedAt != b.ObservedAt {
		return a.ObservedAt < b.ObservedAt
	}
	if a.Source != b.Source {
		return a.Source < b.Source
	}
	if a.Sequence != b.Sequence {
		return a.Sequence < b.Sequence
	}
	if a.ID != b.ID {
		return a.ID < b.ID
	}
	return a.Attempt < b.Attempt
}

func mergeMember(e model.Evidence, backfillSource string, generation int64) MergeMember {
	origin := "v2-write"
	if e.Source == backfillSource {
		origin = "v1-backfill"
	}
	return MergeMember{
		EvidenceID: e.ID,
		Source:     e.Source,
		Sequence:   e.Sequence,
		Generation: generation,
		EventTime:  e.EventTime,
		Attempt:    e.Attempt,
		Value:      e.Value,
		Success:    e.Success,
		Origin:     origin,
	}
}

// BuildMergeRecords reconciles every logical-request group that contains at
// least one backfill row (Source == backfillSource) and at least one live v2
// write from another source. Groups of repeated v1-only retries are ordinary
// sibling evidence and are not reported as cross-writer merges.
//
// Output order and member order are deterministic.
func BuildMergeRecords(events []model.Evidence, backfillSource string) []MergeRecord {
	groups := map[string][]model.Evidence{}
	var keys []string
	for _, e := range events {
		if e.LogicalRequest == "" {
			continue
		}
		if _, ok := groups[e.LogicalRequest]; !ok {
			keys = append(keys, e.LogicalRequest)
		}
		groups[e.LogicalRequest] = append(groups[e.LogicalRequest], e)
	}
	sort.Strings(keys)

	var records []MergeRecord
	for _, key := range keys {
		members := append([]model.Evidence(nil), groups[key]...)
		hasBackfill, hasLive := false, false
		for _, e := range members {
			if e.Source == backfillSource {
				hasBackfill = true
			} else {
				hasLive = true
			}
		}
		if !hasBackfill || !hasLive {
			continue
		}
		sort.SliceStable(members, func(i, j int) bool { return lessEvidence(members[i], members[j]) })
		rec := MergeRecord{
			LogicalRequest: key,
			Resolution:     "deterministic-siblings",
			Canonical:      mergeMember(members[0], backfillSource, 0),
		}
		for _, e := range members {
			m := mergeMember(e, backfillSource, 0)
			rec.Members = append(rec.Members, m)
			if e.Source == backfillSource {
				rec.BackfillIDs = append(rec.BackfillIDs, e.ID)
			} else {
				rec.LiveIDs = append(rec.LiveIDs, e.ID)
			}
		}
		records = append(records, rec)
	}
	return records
}

// CanonicalLogicalRequest returns the deterministic canonical evidence for a
// logical request group and whether the group exists. It is the read-side
// projection used by operators/verifiers that need a single merged value.
func CanonicalLogicalRequest(events []model.Evidence, logicalRequest string) (model.Evidence, bool) {
	var group []model.Evidence
	for _, e := range events {
		if e.LogicalRequest == logicalRequest {
			group = append(group, e)
		}
	}
	if len(group) == 0 {
		return model.Evidence{}, false
	}
	sort.SliceStable(group, func(i, j int) bool { return lessEvidence(group[i], group[j]) })
	return group[0], true
}
