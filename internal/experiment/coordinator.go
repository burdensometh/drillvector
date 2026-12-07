package experiment

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"drillvector/internal/attribution"
	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/planner"
	"drillvector/internal/replay"
	"drillvector/internal/topology"
)

type Action string

const (
	ActionCreate  Action = "create"
	ActionStart   Action = "start"
	ActionSeal    Action = "seal"
	ActionCancel  Action = "cancel"
	ActionAnalyze Action = "analyze"
)

type Audit struct {
	ID           string `json:"id"`
	PlanID       string `json:"plan_id"`
	PlanRevision int64  `json:"plan_revision"`
	Action       Action `json:"action"`
	At           int64  `json:"at"`
	RequestID    string `json:"request_id"`
	InputDigest  string `json:"input_digest"`
	ResultDigest string `json:"result_digest"`
	Error        string `json:"error,omitempty"`
}
type AnalysisRequest struct {
	RequestID          string
	PlanID             string
	PlanRevision       int64
	EvidenceGeneration int64
	Options            attribution.Options
	At                 int64
}
type mutationReceipt struct {
	Digest string
	Audit  Audit
	// Record retains the exact replay record produced by an Analyze request,
	// so an idempotent request-id replay returns the original identity receipt
	// rather than the ledger's latest record for the plan.
	Record *replay.Record
}

type Coordinator struct {
	Catalog  *topology.Catalog
	Plans    *planner.Repository
	Evidence *observe.Store
	Replays  *replay.Ledger
	mu       sync.RWMutex
	audits   []Audit
	requests map[string]mutationReceipt
}

func New(c *topology.Catalog, p *planner.Repository, e *observe.Store, r *replay.Ledger) *Coordinator {
	return &Coordinator{Catalog: c, Plans: p, Evidence: e, Replays: r, requests: map[string]mutationReceipt{}}
}

func (c *Coordinator) check() error {
	if c.Catalog == nil || c.Plans == nil || c.Evidence == nil || c.Replays == nil {
		return errors.New("coordinator dependencies are incomplete")
	}
	return nil
}

func (c *Coordinator) remember(requestID, digest string, a Audit, rec *replay.Record) (Audit, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, ok := c.requests[requestID]; ok {
		if old.Digest != digest {
			return Audit{}, errors.New("request id conflicts with different input")
		}
		return old.Audit, nil
	}
	c.requests[requestID] = mutationReceipt{digest, a, rec}
	c.audits = append(c.audits, a)
	return a, nil
}

func (c *Coordinator) Create(requestID string, p model.Plan, at int64) (model.Plan, Audit, error) {
	if err := c.check(); err != nil {
		return model.Plan{}, Audit{}, err
	}
	if requestID == "" {
		return model.Plan{}, Audit{}, errors.New("request id is required")
	}
	input, _ := model.CanonicalDigest(p)
	c.mu.RLock()
	old, ok := c.requests[requestID]
	c.mu.RUnlock()
	if ok {
		if old.Digest != input {
			return model.Plan{}, Audit{}, errors.New("request id conflict")
		}
		plan, found := c.Plans.Get(old.Audit.PlanID, old.Audit.PlanRevision)
		return plan, old.Audit, missing(found)
	}
	created, err := c.Plans.Create(requestID, p)
	a := Audit{ID: auditID(requestID, ActionCreate), PlanID: p.ID, PlanRevision: p.Revision, Action: ActionCreate, At: at, RequestID: requestID, InputDigest: input}
	if err != nil {
		a.Error = err.Error()
	} else {
		a.ResultDigest, _ = model.CanonicalDigest(created)
	}
	a, rememberErr := c.remember(requestID, input, a, nil)
	if rememberErr != nil {
		return model.Plan{}, Audit{}, rememberErr
	}
	return created, a, err
}

func (c *Coordinator) Start(requestID, planID string, at int64) (model.Plan, Audit, error) {
	return c.transition(requestID, planID, model.PlanScheduled, model.PlanRunning, ActionStart, at)
}
func (c *Coordinator) Seal(requestID, planID string, at int64) (model.Plan, Audit, error) {
	return c.transition(requestID, planID, model.PlanRunning, model.PlanSealed, ActionSeal, at)
}
func (c *Coordinator) Cancel(requestID, planID string, at int64) (model.Plan, Audit, error) {
	p, ok := c.Plans.Get(planID, 0)
	if !ok {
		return model.Plan{}, Audit{}, fmt.Errorf("unknown plan %s", planID)
	}
	return c.transition(requestID, planID, p.State, model.PlanCancelled, ActionCancel, at)
}

func (c *Coordinator) transition(requestID, planID string, from, to model.PlanState, action Action, at int64) (model.Plan, Audit, error) {
	if err := c.check(); err != nil {
		return model.Plan{}, Audit{}, err
	}
	input, _ := model.CanonicalDigest(struct {
		PlanID   string `json:"plan_id"`
		From, To model.PlanState
		At       int64 `json:"at"`
	}{planID, from, to, at})
	c.mu.RLock()
	old, ok := c.requests[requestID]
	c.mu.RUnlock()
	if ok {
		if old.Digest != input {
			return model.Plan{}, Audit{}, errors.New("request id conflict")
		}
		p, found := c.Plans.Get(old.Audit.PlanID, old.Audit.PlanRevision)
		return p, old.Audit, missing(found)
	}
	p, err := c.Plans.Transition(planID, from, to, at)
	a := Audit{ID: auditID(requestID, action), PlanID: planID, Action: action, At: at, RequestID: requestID, InputDigest: input}
	if err != nil {
		a.Error = err.Error()
	} else {
		a.PlanRevision = p.Revision
		a.ResultDigest, _ = model.CanonicalDigest(p)
	}
	a, rememberErr := c.remember(requestID, input, a, nil)
	if rememberErr != nil {
		return model.Plan{}, Audit{}, rememberErr
	}
	return p, a, err
}

func (c *Coordinator) Analyze(req AnalysisRequest) (replay.Record, Audit, error) {
	if err := c.check(); err != nil {
		return replay.Record{}, Audit{}, err
	}
	if req.RequestID == "" {
		return replay.Record{}, Audit{}, errors.New("request id is required")
	}
	if req.At == 0 {
		req.At = time.Now().UnixNano()
	}
	input, _ := model.CanonicalDigest(req)
	c.mu.RLock()
	old, ok := c.requests[req.RequestID]
	c.mu.RUnlock()
	if ok {
		if old.Digest != input {
			return replay.Record{}, Audit{}, errors.New("request id conflict")
		}
		if old.Record != nil {
			return *old.Record, old.Audit, nil
		}
		rec, found := c.Replays.Latest(old.Audit.PlanID, old.Audit.PlanRevision)
		if !found {
			return replay.Record{}, Audit{}, errors.New("remembered analysis result is unavailable")
		}
		return rec, old.Audit, nil
	}
	p, ok := c.Plans.Get(req.PlanID, req.PlanRevision)
	if !ok {
		return replay.Record{}, Audit{}, fmt.Errorf("plan %s revision %d unavailable", req.PlanID, req.PlanRevision)
	}
	g, ok := c.Catalog.Get(p.TopologyRevision)
	if !ok {
		return replay.Record{}, Audit{}, errors.New("pinned topology unavailable")
	}
	snap := c.Evidence.Snapshot()
	var err error
	if req.EvidenceGeneration > 0 {
		snap, err = c.Evidence.SnapshotAt(req.EvidenceGeneration)
		if err != nil {
			return replay.Record{}, Audit{}, err
		}
	}
	rec, err := c.Replays.Recompute(&attribution.Engine{Graph: g}, p, snap, req.Options, req.At)
	a := Audit{ID: auditID(req.RequestID, ActionAnalyze), PlanID: p.ID, PlanRevision: p.Revision, Action: ActionAnalyze, At: req.At, RequestID: req.RequestID, InputDigest: input}
	if err != nil {
		a.Error = err.Error()
	} else {
		a.ResultDigest = rec.Result.Digest
	}
	var rememberedRecord *replay.Record
	if err == nil {
		recCopy := rec
		rememberedRecord = &recCopy
	}
	a, rememberErr := c.remember(req.RequestID, input, a, rememberedRecord)
	if rememberErr != nil {
		return replay.Record{}, Audit{}, rememberErr
	}
	return rec, a, err
}

func auditID(requestID string, action Action) string {
	d, _ := model.CanonicalDigest(struct {
		Request string `json:"request"`
		Action  Action `json:"action"`
	}{requestID, action})
	return "audit-" + d[:16]
}
func missing(ok bool) error {
	if ok {
		return nil
	}
	return errors.New("remembered plan revision unavailable")
}
func (c *Coordinator) AuditLog() []Audit {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := append([]Audit(nil), c.audits...)
	sort.Slice(out, func(i, j int) bool {
		if out[i].At != out[j].At {
			return out[i].At < out[j].At
		}
		return out[i].ID < out[j].ID
	})
	return out
}
func (c *Coordinator) AuditByPlan(planID string) []Audit {
	all := c.AuditLog()
	out := all[:0]
	for _, a := range all {
		if a.PlanID == planID {
			out = append(out, a)
		}
	}
	return out
}
