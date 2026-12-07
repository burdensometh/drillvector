package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"drillvector/internal/attribution"
	"drillvector/internal/baseline"
	"drillvector/internal/model"
	"drillvector/internal/observe"
	"drillvector/internal/planner"
	"drillvector/internal/replay"
	"drillvector/internal/topology"
)

type Server struct {
	Catalog   *topology.Catalog
	Plans     *planner.Repository
	Evidence  *observe.Store
	Replays   *replay.Ledger
	Baselines *baseline.Ledger
	Logger    *slog.Logger
	MaxBody   int64
}

func NewServer(c *topology.Catalog, p *planner.Repository, e *observe.Store, r *replay.Ledger, b *baseline.Ledger) *Server {
	return &Server{Catalog: c, Plans: p, Evidence: e, Replays: r, Baselines: b, Logger: slog.Default(), MaxBody: 1 << 20}
}

func (s *Server) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /healthz", s.health)
	m.HandleFunc("GET /v1/topologies/{revision}", s.getTopology)
	m.HandleFunc("GET /v1/plans", s.listPlans)
	m.HandleFunc("GET /v1/plans/{id}", s.getPlan)
	m.HandleFunc("POST /v1/plans/{id}/start", s.startPlan)
	m.HandleFunc("POST /v1/plans/{id}/seal", s.sealPlan)
	m.HandleFunc("POST /v1/evidence", s.appendEvidence)
	m.HandleFunc("GET /v1/evidence/snapshot", s.snapshot)
	m.HandleFunc("POST /v1/plans/{id}/analyze", s.analyze)
	m.HandleFunc("POST /v1/plans/{id}/baseline-correct", s.baselineCorrect)
	m.HandleFunc("GET /v1/plans/{id}/baseline-corrections", s.baselineHistory)
	return recoverMiddleware(s.Logger, m)
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "evidence_generation": s.Evidence.Generation()})
}

func (s *Server) getTopology(w http.ResponseWriter, r *http.Request) {
	g, ok := s.Catalog.Get(r.PathValue("revision"))
	if !ok {
		problem(w, http.StatusNotFound, "topology not found")
		return
	}
	writeJSON(w, http.StatusOK, g.Snapshot())
}
func (s *Server) listPlans(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"plans": s.Plans.List()})
}
func (s *Server) getPlan(w http.ResponseWriter, r *http.Request) {
	rev, _ := strconv.ParseInt(r.URL.Query().Get("revision"), 10, 64)
	p, ok := s.Plans.Get(r.PathValue("id"), rev)
	if !ok {
		problem(w, http.StatusNotFound, "plan not found")
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) startPlan(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	p, err := s.Plans.Transition(id, model.PlanScheduled, model.PlanRunning, time.Now().UnixNano())
	if err != nil {
		problem(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, p)
}
func (s *Server) sealPlan(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	p, err := s.Plans.Transition(id, model.PlanRunning, model.PlanSealed, time.Now().UnixNano())
	if err != nil {
		problem(w, http.StatusConflict, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) appendEvidence(w http.ResponseWriter, r *http.Request) {
	var e model.Evidence
	if err := decodeJSON(w, r, s.MaxBody, &e); err != nil {
		return
	}
	receipt, err := s.Evidence.Append(e)
	if err != nil {
		problem(w, http.StatusConflict, err.Error())
		return
	}
	status := http.StatusCreated
	if receipt.Duplicate {
		status = http.StatusOK
	}
	writeJSON(w, status, receipt)
}
func (s *Server) snapshot(w http.ResponseWriter, r *http.Request) {
	generation, _ := strconv.ParseInt(r.URL.Query().Get("generation"), 10, 64)
	if generation == 0 {
		writeJSON(w, http.StatusOK, s.Evidence.Snapshot())
		return
	}
	snap, err := s.Evidence.SnapshotAt(generation)
	if err != nil {
		problem(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

type analyzeRequest struct {
	PlanRevision        int64   `json:"plan_revision"`
	EvidenceGeneration  int64   `json:"evidence_generation"`
	PreStart            int64   `json:"pre_start"`
	PreEnd              int64   `json:"pre_end"`
	PostStart           int64   `json:"post_start"`
	PostEnd             int64   `json:"post_end"`
	Confidence          float64 `json:"confidence"`
	BootstrapIterations int     `json:"bootstrap_iterations"`
	Seed                int64   `json:"seed"`
	ExcludeOverlap      bool    `json:"exclude_overlap"`
	DeduplicateRetries  bool    `json:"deduplicate_retries"`
}

func (s *Server) analyze(w http.ResponseWriter, r *http.Request) {
	var req analyzeRequest
	if err := decodeJSON(w, r, s.MaxBody, &req); err != nil {
		return
	}
	p, ok := s.Plans.Get(r.PathValue("id"), req.PlanRevision)
	if !ok {
		problem(w, http.StatusNotFound, "plan revision not found")
		return
	}
	g, ok := s.Catalog.Get(p.TopologyRevision)
	if !ok {
		problem(w, http.StatusConflict, "topology revision is unavailable")
		return
	}
	snap := s.Evidence.Snapshot()
	var err error
	if req.EvidenceGeneration > 0 {
		snap, err = s.Evidence.SnapshotAt(req.EvidenceGeneration)
		if err != nil {
			problem(w, http.StatusNotFound, err.Error())
			return
		}
	}
	opts := attribution.Options{PreWindow: model.Window{Start: req.PreStart, End: req.PreEnd}, PostWindow: model.Window{Start: req.PostStart, End: req.PostEnd}, Confidence: req.Confidence, BootstrapIterations: req.BootstrapIterations, Seed: req.Seed, ExcludeOverlap: req.ExcludeOverlap, DeduplicateRetries: req.DeduplicateRetries}
	record, err := s.Replays.Recompute(&attribution.Engine{Graph: g}, p, snap, opts, time.Now().UnixNano())
	if err != nil {
		problem(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, record)
}

type baselineCorrectRequest struct {
	PlanRevision       int64  `json:"plan_revision"`
	EvidenceGeneration int64  `json:"evidence_generation"`
	ReferenceID        string `json:"reference_id"`
	BaselineServiceID  string `json:"baseline_service_id"`
	// Metric defaults to the plan metric when empty.
	Metric         string `json:"metric"`
	PreStart       int64  `json:"pre_start"`
	PreEnd         int64  `json:"pre_end"`
	PostStart      int64  `json:"post_start"`
	PostEnd        int64  `json:"post_end"`
	MinimumSamples int    `json:"minimum_samples"`
	// AttributionDigest optionally pins the owning attribution report so the
	// correction can be reconciled with its plan/evidence/options tuple.
	AttributionDigest string `json:"attribution_digest"`
}

func (s *Server) baselineCorrect(w http.ResponseWriter, r *http.Request) {
	if s.Baselines == nil {
		problem(w, http.StatusConflict, "baseline correction ledger is not configured")
		return
	}
	var req baselineCorrectRequest
	if err := decodeJSON(w, r, s.MaxBody, &req); err != nil {
		return
	}
	p, ok := s.Plans.Get(r.PathValue("id"), req.PlanRevision)
	if !ok {
		problem(w, http.StatusNotFound, "plan revision not found")
		return
	}
	g, ok := s.Catalog.Get(p.TopologyRevision)
	if !ok {
		problem(w, http.StatusConflict, "topology revision is unavailable")
		return
	}
	metric := req.Metric
	if metric == "" {
		metric = p.Metric
	}
	ref, err := baseline.NewReference(req.ReferenceID, g.Revision(), req.BaselineServiceID, metric,
		model.Window{Start: req.PreStart, End: req.PreEnd},
		model.Window{Start: req.PostStart, End: req.PostEnd}, req.MinimumSamples)
	if err != nil {
		problem(w, http.StatusBadRequest, err.Error())
		return
	}
	snap := s.Evidence.Snapshot()
	if req.EvidenceGeneration > 0 {
		snap, err = s.Evidence.SnapshotAt(req.EvidenceGeneration)
		if err != nil {
			problem(w, http.StatusNotFound, err.Error())
			return
		}
	}
	report, err := (&baseline.Corrector{Graph: g, Reference: ref}).Correct(p, snap, req.AttributionDigest, nil, time.Now().UnixNano())
	if err != nil {
		problem(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	// The same frozen inputs replay to the same revision instead of appending a
	// duplicate; new baseline evidence opens a new revision of the same chain.
	rec, err := s.Baselines.Append(report)
	if err != nil {
		problem(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

func (s *Server) baselineHistory(w http.ResponseWriter, r *http.Request) {
	if s.Baselines == nil {
		problem(w, http.StatusConflict, "baseline correction ledger is not configured")
		return
	}
	rev, _ := strconv.ParseInt(r.URL.Query().Get("plan_revision"), 10, 64)
	p, ok := s.Plans.Get(r.PathValue("id"), rev)
	if !ok {
		problem(w, http.StatusNotFound, "plan revision not found")
		return
	}
	digest := r.URL.Query().Get("reference_digest")
	if digest == "" {
		problem(w, http.StatusBadRequest, "reference_digest is required")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"revisions": s.Baselines.HistoryByDigest(p.ID, p.Revision, digest)})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, max int64, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, max)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		problem(w, http.StatusBadRequest, err.Error())
		return err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("multiple JSON values")
		}
		problem(w, http.StatusBadRequest, err.Error())
		return err
	}
	return nil
}
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func problem(w http.ResponseWriter, status int, detail string) {
	writeJSON(w, status, map[string]any{"type": "about:blank", "title": http.StatusText(status), "status": status, "detail": detail})
}
func recoverMiddleware(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				logger.Error("request panic", "panic", fmt.Sprint(v), "path", r.URL.Path)
				problem(w, http.StatusInternalServerError, "internal error")
			}
		}()
		if strings.Contains(r.URL.Path, "//") {
			problem(w, http.StatusBadRequest, "invalid path")
			return
		}
		next.ServeHTTP(w, r)
	})
}
