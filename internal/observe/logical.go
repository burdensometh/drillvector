package observe

import (
	"fmt"

	"drillvector/internal/model"
)

// Deterministic policies for collisions between a v1 backfill and live v2
// writes that target the same LogicalRequest.
const (
	// LogicalConflictMerge keeps both observations as distinct immutable
	// positions and exposes a deterministic ordered merge group.
	LogicalConflictMerge = "merge"
	// LogicalConflictReject refuses the backfill record when an overlapping
	// live v2 write already exists; the batch remains resumable.
	LogicalConflictReject = "reject"
)

// LogicalConflictError reports a same-logical-request collision under the
// reject policy. The incoming backfill was not persisted.
type LogicalConflictError struct {
	LogicalRequest string
	Incoming       model.Evidence
	Existing       []model.Evidence
}

func (e *LogicalConflictError) Error() string {
	return fmt.Sprintf("logical request %q already has %d v2 write(s); conflict policy is reject", e.LogicalRequest, len(e.Existing))
}
