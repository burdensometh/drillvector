package baseline

import (
	"errors"
	"fmt"
	"sort"
	"sync"

	"drillvector/internal/model"
)

// Record is one immutable entry in a correction chain. Chains are keyed by
// (plan id, plan revision, frozen reference digest): new baseline evidence
// therefore lands as a new revision of the same chain, while a changed
// reference citation starts a different chain rather than rewriting history.
type Record struct {
	Revision int64            `json:"revision"`
	Report   CorrectionReport `json:"report"`
}

// Ledger is the append-only store of correction revisions.
type Ledger struct {
	mu      sync.RWMutex
	records map[string][]Record
}

func NewLedger() *Ledger { return &Ledger{records: map[string][]Record{}} }

func chainKey(planID string, planRevision int64, referenceDigest string) string {
	return fmt.Sprintf("%s/%d/%s", planID, planRevision, referenceDigest)
}

// Append stores a report as the next revision of its chain. Recomputing the
// same frozen inputs returns the same content digest, which is treated as an
// idempotent replay of the existing revision instead of a new one. Any other
// report on the same chain opens a new revision; existing revisions are never
// modified.
func (l *Ledger) Append(report CorrectionReport) (Record, error) {
	if report.Digest == "" {
		return Record{}, errors.New("correction report must carry a digest")
	}
	if report.Reference.Digest == "" {
		return Record{}, errors.New("correction report must pin a frozen reference")
	}
	key := chainKey(report.PlanID, report.PlanRevision, report.Reference.Digest)
	l.mu.Lock()
	defer l.mu.Unlock()
	chain := l.records[key]
	for _, rec := range chain {
		if rec.Report.Digest == report.Digest {
			return rec, nil
		}
	}
	rec := Record{Revision: int64(len(chain) + 1), Report: report}
	l.records[key] = append(chain, rec)
	return rec, nil
}

// History returns every revision of a chain, oldest first.
func (l *Ledger) History(planID string, planRevision int64, ref Reference) []Record {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return append([]Record(nil), l.records[chainKey(planID, planRevision, ref.Digest)]...)
}

// HistoryByDigest looks up a chain using only the frozen reference digest, as
// returned on an earlier correction record.
func (l *Ledger) HistoryByDigest(planID string, planRevision int64, referenceDigest string) []Record {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return append([]Record(nil), l.records[chainKey(planID, planRevision, referenceDigest)]...)
}

// Latest returns the most recent revision of a chain.
func (l *Ledger) Latest(planID string, planRevision int64, ref Reference) (Record, bool) {
	chain := l.History(planID, planRevision, ref)
	if len(chain) == 0 {
		return Record{}, false
	}
	return chain[len(chain)-1], true
}

// Chains lists the stored chain keys in deterministic order.
func (l *Ledger) Chains() []string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]string, 0, len(l.records))
	for k := range l.records {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Recompute reruns the correction against the frozen inputs and confirms the
// resulting report reproduces the stored revision exactly, including every
// bucket status and exclusion reason. A mismatch means the stored revision no
// longer follows from its pinned plan, evidence generation and reference.
func Recompute(c *Corrector, plan model.Plan, snapshot model.EvidenceSnapshot, stored Record) (CorrectionReport, error) {
	if stored.Report.EvidenceGeneration != snapshot.Generation {
		return CorrectionReport{}, fmt.Errorf("evidence generation mismatch: stored %d supplied %d", stored.Report.EvidenceGeneration, snapshot.Generation)
	}
	if stored.Report.Reference.Digest != c.Reference.Digest {
		return CorrectionReport{}, errors.New("reference digest mismatch")
	}
	fresh, err := c.Correct(plan, snapshot, stored.Report.AttributionDigest, stored.Report.Excluded, stored.Report.CreatedAt)
	if err != nil {
		return CorrectionReport{}, err
	}
	if fresh.Digest != stored.Report.Digest {
		return fresh, fmt.Errorf("correction revision %d is not reproducible: digest %s != %s", stored.Revision, fresh.Digest, stored.Report.Digest)
	}
	return fresh, nil
}

// SnapshotProvider returns the frozen evidence snapshot for a generation. It
// lets chain verification replay each revision at the generation it pinned
// instead of forcing every revision through the newest evidence.
type SnapshotProvider func(generation int64) (model.EvidenceSnapshot, error)

// VerifyReplay runs Recompute against every revision the ledger holds for a
// chain, fetching each revision's own pinned evidence generation, and returns
// the first reproducibility failure.
func (l *Ledger) VerifyReplay(c *Corrector, plan model.Plan, snapshots SnapshotProvider, ref Reference) error {
	for _, rec := range l.History(plan.ID, plan.Revision, ref) {
		snap, err := snapshots(rec.Report.EvidenceGeneration)
		if err != nil {
			return err
		}
		if _, err := Recompute(c, plan, snap, rec); err != nil {
			return err
		}
	}
	return nil
}
