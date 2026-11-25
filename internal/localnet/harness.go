package localnet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"drillvector/internal/model"
)

type Behavior struct {
	BaseDelay    time.Duration
	FailureEvery int
	Status       int
	Payload      string
}
type Receipt struct {
	Service    string `json:"service"`
	Request    string `json:"request"`
	Sequence   uint64 `json:"sequence"`
	StartedAt  int64  `json:"started_at"`
	FinishedAt int64  `json:"finished_at"`
	Status     int    `json:"status"`
	Bytes      int    `json:"bytes"`
	Perturbed  bool   `json:"perturbed"`
}
type service struct {
	id            string
	server        *http.Server
	listener      net.Listener
	url           string
	behavior      Behavior
	sequence      atomic.Uint64
	mu            sync.RWMutex
	perturbations []model.Perturbation
	receipts      []Receipt
}
type Harness struct {
	mu       sync.Mutex
	services map[string]*service
}

func New() *Harness { return &Harness{services: map[string]*service{}} }

func (h *Harness) Start(id string, b Behavior) error {
	if id == "" {
		return errors.New("service id is required")
	}
	if b.Status == 0 {
		b.Status = http.StatusOK
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	s := &service{id: id, listener: ln, url: "http://" + ln.Addr().String(), behavior: b}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /work/{request}", s.handle)
	s.server = &http.Server{Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	h.mu.Lock()
	if _, ok := h.services[id]; ok {
		h.mu.Unlock()
		ln.Close()
		return fmt.Errorf("service %s already started", id)
	}
	h.services[id] = s
	h.mu.Unlock()
	go func() { _ = s.server.Serve(ln) }()
	return nil
}

func (s *service) handle(w http.ResponseWriter, r *http.Request) {
	seq := s.sequence.Add(1)
	started := time.Now()
	s.mu.RLock()
	b := s.behavior
	ps := append([]model.Perturbation(nil), s.perturbations...)
	s.mu.RUnlock()
	delay := b.BaseDelay
	status := b.Status
	perturbed := false
	now := started.UnixNano()
	for _, p := range ps {
		if now < p.Start || now >= p.End {
			continue
		}
		perturbed = true
		switch p.Kind {
		case model.Latency:
			delay += time.Duration(p.Magnitude * float64(time.Millisecond))
		case model.ErrorRate:
			if seq%2 == 0 {
				status = http.StatusServiceUnavailable
			}
		case model.Unavailable:
			status = http.StatusServiceUnavailable
		}
	}
	if b.FailureEvery > 0 && int(seq)%b.FailureEvery == 0 {
		status = http.StatusServiceUnavailable
	}
	timer := time.NewTimer(delay)
	select {
	case <-r.Context().Done():
		timer.Stop()
		return
	case <-timer.C:
	}
	payload := b.Payload
	if payload == "" {
		payload = "ok"
	}
	w.WriteHeader(status)
	n, _ := io.WriteString(w, payload)
	receipt := Receipt{Service: s.id, Request: r.PathValue("request"), Sequence: seq, StartedAt: started.UnixNano(), FinishedAt: time.Now().UnixNano(), Status: status, Bytes: n, Perturbed: perturbed}
	s.mu.Lock()
	s.receipts = append(s.receipts, receipt)
	s.mu.Unlock()
}

func (h *Harness) URL(id string) (string, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	s, ok := h.services[id]
	if !ok {
		return "", false
	}
	return s.url, true
}

func (h *Harness) Apply(serviceID string, p model.Perturbation) error {
	if p.ServiceID != serviceID {
		return errors.New("perturbation service mismatch")
	}
	if err := model.ValidatePerturbation(p); err != nil {
		return err
	}
	h.mu.Lock()
	s, ok := h.services[serviceID]
	h.mu.Unlock()
	if !ok {
		return fmt.Errorf("service %s is not running", serviceID)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, old := range s.perturbations {
		if old.ID == p.ID {
			if old == p {
				return nil
			}
			return fmt.Errorf("perturbation %s conflicts", p.ID)
		}
	}
	s.perturbations = append(s.perturbations, p)
	sort.Slice(s.perturbations, func(i, j int) bool { return s.perturbations[i].ID < s.perturbations[j].ID })
	return nil
}

func (h *Harness) Request(ctx context.Context, serviceID, requestID string) (Receipt, error) {
	url, ok := h.URL(serviceID)
	if !ok {
		return Receipt{}, fmt.Errorf("service %s is not running", serviceID)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/work/"+requestID, nil)
	if err != nil {
		return Receipt{}, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return Receipt{}, err
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	h.mu.Lock()
	s := h.services[serviceID]
	h.mu.Unlock()
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.receipts) == 0 {
		return Receipt{}, errors.New("service did not record request")
	}
	return s.receipts[len(s.receipts)-1], nil
}

func (h *Harness) Receipts(serviceID string) []Receipt {
	h.mu.Lock()
	s := h.services[serviceID]
	h.mu.Unlock()
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]Receipt(nil), s.receipts...)
}
func (h *Harness) Snapshot() ([]byte, error) {
	h.mu.Lock()
	services := make([]*service, 0, len(h.services))
	for _, s := range h.services {
		services = append(services, s)
	}
	h.mu.Unlock()
	sort.Slice(services, func(i, j int) bool { return services[i].id < services[j].id })
	all := map[string][]Receipt{}
	for _, s := range services {
		all[s.id] = h.Receipts(s.id)
	}
	return json.Marshal(all)
}

func (h *Harness) Close(ctx context.Context) error {
	h.mu.Lock()
	services := make([]*service, 0, len(h.services))
	for _, s := range h.services {
		services = append(services, s)
	}
	h.services = map[string]*service{}
	h.mu.Unlock()
	var first error
	for _, s := range services {
		if err := s.server.Shutdown(ctx); err != nil && first == nil {
			first = err
		}
	}
	return first
}
