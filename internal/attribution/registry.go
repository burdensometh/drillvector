package attribution

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"

	"drillvector/internal/contamination"
	"drillvector/internal/model"
	"drillvector/internal/planner"
	"drillvector/internal/stats"
	"drillvector/internal/topology"
)

// EstimatorFunc computes the point estimate and confidence interval for a
// prepared set of cluster strata. Implementations must be deterministic for a
// given seed when they use randomness.
type EstimatorFunc func(clusters []stats.Cluster, level float64, iterations int, seed int64) (model.Interval, error)

// Estimator is a versioned confidence-interval / effect estimator.
type Estimator struct {
	Name       string
	Version    string
	Stochastic bool
	Run        EstimatorFunc
}

// Ref returns the model.MethodRef identity of the estimator.
func (e Estimator) Ref() model.MethodRef { return model.MethodRef{Name: e.Name, Version: e.Version} }

// EstimatorRegistry is a strict, versioned catalog of CI methods. An unknown
// name (or unknown version) is an error: the engine never silently falls back
// to a default implementation for an explicitly requested method.
type EstimatorRegistry struct {
	mu      sync.RWMutex
	items   map[string]Estimator // key "name@version"
	aliases map[string]string    // name or name@version or legacy label -> key
}

func NewEstimatorRegistry() *EstimatorRegistry {
	return &EstimatorRegistry{items: map[string]Estimator{}, aliases: map[string]string{}}
}

func estimatorKey(name, version string) string {
	if version == "" {
		version = model.VersionV1
	}
	return name + "@" + version
}

// Register adds a versioned estimator. Registering the same name@version
// twice with a different implementation is rejected.
func (r *EstimatorRegistry) Register(e Estimator) error {
	if e.Name == "" || e.Version == "" {
		return errors.New("estimator name and version are required")
	}
	if e.Run == nil {
		return fmt.Errorf("estimator %s has no implementation", e.Name)
	}
	key := estimatorKey(e.Name, e.Version)
	r.mu.Lock()
	defer r.mu.Unlock()
	if old, ok := r.items[key]; ok {
		if fmt.Sprintf("%p", old.Run) != fmt.Sprintf("%p", e.Run) {
			return fmt.Errorf("estimator %s is already registered with a different implementation", key)
		}
		return nil
	}
	r.items[key] = e
	r.aliases[e.Name] = key
	r.aliases[key] = key
	return nil
}

// Resolve accepts "name", "name@version", "name@v1" and the frozen legacy
// method label. An empty name resolves to the frozen baseline estimator.
func (r *EstimatorRegistry) Resolve(name, version string) (Estimator, error) {
	if name == "" && version == "" {
		name = model.EstimatorLegacyDiDBootstrap
		version = model.VersionV1
	}
	if strings.HasPrefix(version, "v") {
		version = strings.TrimPrefix(version, "v")
	}
	lookup := name
	if version != "" {
		lookup = estimatorKey(name, version)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if key, ok := r.aliases[lookup]; ok {
		if e, ok := r.items[key]; ok {
			return e, nil
		}
	}
	if e, ok := r.items[lookup]; ok {
		return e, nil
	}
	known := r.NamesLocked()
	return Estimator{}, fmt.Errorf("unknown confidence-interval method %q%s; registered methods: %s", name, versionSuffix(version), strings.Join(known, ", "))
}

func versionSuffix(v string) string {
	if v == "" {
		return ""
	}
	return "@" + v
}

// Names returns the sorted canonical name@version list.
func (r *EstimatorRegistry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.NamesLocked()
}

func (r *EstimatorRegistry) NamesLocked() []string {
	out := make([]string, 0, len(r.items))
	for k := range r.items {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// List returns all registered estimators sorted by identity.
func (r *EstimatorRegistry) List() []Estimator {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Estimator, 0, len(r.items))
	for _, e := range r.items {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].Version < out[j].Version
	})
	return out
}

// MethodInfo is the JSON-safe catalog description of an estimator.
type MethodInfo struct {
	Name       string `json:"name"`
	Version    string `json:"version"`
	Stochastic bool   `json:"stochastic"`
}

// Info returns JSON-safe catalog metadata.
func (r *EstimatorRegistry) Info() []MethodInfo {
	list := r.List()
	out := make([]MethodInfo, 0, len(list))
	for _, e := range list {
		out = append(out, MethodInfo{Name: e.Name, Version: e.Version, Stochastic: e.Stochastic})
	}
	return out
}

// UnitExcluder returns the set of unit ids excluded by a contamination
// strategy, mapped to a human-readable exclusion reason.
type UnitExcluder func(plan model.Plan, snapshot model.EvidenceSnapshot, rules model.ExclusionRules, g *topology.Graph) (map[string]string, error)

// Strategy is a versioned contamination / exclusion strategy.
type Strategy struct {
	Name    string
	Version string
	Run     UnitExcluder
}

func (s Strategy) Ref() model.MethodRef { return model.MethodRef{Name: s.Name, Version: s.Version} }

// StrategyRegistry is the strict catalog of contamination strategies.
type StrategyRegistry struct {
	mu      sync.RWMutex
	items   map[string]Strategy
	aliases map[string]string
}

func NewStrategyRegistry() *StrategyRegistry {
	return &StrategyRegistry{items: map[string]Strategy{}, aliases: map[string]string{}}
}

func (r *StrategyRegistry) Register(s Strategy) error {
	if s.Name == "" || s.Version == "" {
		return errors.New("strategy name and version are required")
	}
	if s.Run == nil {
		return fmt.Errorf("strategy %s has no implementation", s.Name)
	}
	key := estimatorKey(s.Name, s.Version)
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.items[key]; ok {
		return fmt.Errorf("strategy %s is already registered", key)
	}
	r.items[key] = s
	r.aliases[s.Name] = key
	r.aliases[key] = key
	return nil
}

func (r *StrategyRegistry) Resolve(name, version string) (Strategy, error) {
	if name == "" && version == "" {
		name = model.StrategyLegacyOverlap
		version = model.VersionV1
	}
	if strings.HasPrefix(version, "v") {
		version = strings.TrimPrefix(version, "v")
	}
	lookup := name
	if version != "" {
		lookup = estimatorKey(name, version)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if key, ok := r.aliases[lookup]; ok {
		if s, ok := r.items[key]; ok {
			return s, nil
		}
	}
	if s, ok := r.items[lookup]; ok {
		return s, nil
	}
	known := make([]string, 0, len(r.items))
	for k := range r.items {
		known = append(known, k)
	}
	sort.Strings(known)
	return Strategy{}, fmt.Errorf("unknown contamination strategy %q%s; registered strategies: %s", name, versionSuffix(version), strings.Join(known, ", "))
}

func (r *StrategyRegistry) List() []Strategy {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Strategy, 0, len(r.items))
	for _, s := range r.items {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].Version < out[j].Version
	})
	return out
}

// StrategyInfo is the JSON-safe catalog description of a strategy.
type StrategyInfo struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// Info returns JSON-safe catalog metadata.
func (r *StrategyRegistry) Info() []StrategyInfo {
	list := r.List()
	out := make([]StrategyInfo, 0, len(list))
	for _, s := range list {
		out = append(out, StrategyInfo{Name: s.Name, Version: s.Version})
	}
	return out
}

var (
	defaultEstimators = newDefaultEstimatorRegistry()
	defaultStrategies = newDefaultStrategyRegistry()
)

// DefaultEstimatorRegistry returns the shared built-in CI method catalog.
func DefaultEstimatorRegistry() *EstimatorRegistry { return defaultEstimators }

// DefaultStrategyRegistry returns the shared built-in contamination catalog.
func DefaultStrategyRegistry() *StrategyRegistry { return defaultStrategies }

func bootstrapEstimatorRun(clusters []stats.Cluster, level float64, iterations int, seed int64) (model.Interval, error) {
	estimate, lower, upper, err := stats.ClusterBootstrap(clusters, iterations, seed, level)
	if err != nil {
		return model.Interval{}, err
	}
	return model.Interval{Estimate: estimate, Lower: lower, Upper: upper, Level: level}, nil
}

func normalEstimatorRun(clusters []stats.Cluster, level float64, _ int, _ int64) (model.Interval, error) {
	estimate, lower, upper, err := stats.ClusterNormal(clusters, level)
	if err != nil {
		return model.Interval{}, err
	}
	return model.Interval{Estimate: estimate, Lower: lower, Upper: upper, Level: level}, nil
}

func newDefaultEstimatorRegistry() *EstimatorRegistry {
	r := NewEstimatorRegistry()
	mustRegister := func(e Estimator) {
		if err := r.Register(e); err != nil {
			panic(err)
		}
	}
	// The frozen baseline method, registered under its historical Method
	// label so old analysis identities remain explicitly reproducible.
	mustRegister(Estimator{Name: model.EstimatorLegacyDiDBootstrap, Version: model.VersionV1, Stochastic: true, Run: bootstrapEstimatorRun})
	// Canonical name for the same cluster percentile bootstrap algorithm.
	mustRegister(Estimator{Name: model.EstimatorClusterBootstrap, Version: model.VersionV1, Stochastic: true, Run: bootstrapEstimatorRun})
	// Deterministic normal approximation over independent cluster DiD values.
	mustRegister(Estimator{Name: model.EstimatorClusterNormal, Version: model.VersionV1, Stochastic: false, Run: normalEstimatorRun})
	return r
}

func newDefaultStrategyRegistry() *StrategyRegistry {
	r := NewStrategyRegistry()
	mustRegister := func(s Strategy) {
		if err := r.Register(s); err != nil {
			panic(err)
		}
	}
	mustRegister(Strategy{Name: model.StrategyNone, Version: model.VersionV1, Run: func(_ model.Plan, _ model.EvidenceSnapshot, _ model.ExclusionRules, _ *topology.Graph) (map[string]string, error) {
		return map[string]string{}, nil
	}})
	mustRegister(Strategy{Name: model.StrategyLegacyOverlap, Version: model.VersionV1, Run: func(plan model.Plan, snapshot model.EvidenceSnapshot, _ model.ExclusionRules, _ *topology.Graph) (map[string]string, error) {
		units := legacyOverlapUnits(plan, snapshot)
		out := make(map[string]string, len(units))
		for u := range units {
			out[u] = "unit was exposed to overlapping perturbations"
		}
		return out, nil
	}})
	mustRegister(Strategy{Name: model.StrategyTopologyExposure, Version: model.VersionV1, Run: topologyExposureUnits})
	mustRegister(Strategy{Name: model.StrategyOverlapPolicy, Version: model.VersionV1, Run: overlapPolicyUnits})
	return r
}

// legacyOverlapUnits is the frozen baseline contamination heuristic: a unit is
// flagged when any of its evidence rows carries a comma-separated perturbation
// id list or references a perturbation participating in a plan overlap group.
func legacyOverlapUnits(plan model.Plan, snapshot model.EvidenceSnapshot) map[string]bool {
	out := map[string]bool{}
	for _, ev := range snapshot.Events {
		if ev.PerturbationID == "" {
			continue
		}
		parts := strings.Split(ev.PerturbationID, ",")
		if len(parts) > 1 {
			out[ev.UnitID] = true
		}
	}
	groups := planner.OverlapGroups(plan)
	if len(groups) == 0 {
		return out
	}
	for _, ev := range snapshot.Events {
		for _, g := range groups {
			for _, id := range g {
				if ev.PerturbationID == id {
					out[ev.UnitID] = true
				}
			}
		}
	}
	return out
}

// topologyExposureUnits excludes every assigned unit whose stratum service has
// graph exposure to any planned perturbation at or above the configured
// threshold. The effective default threshold is 1, i.e. direct-hit services.
func topologyExposureUnits(plan model.Plan, _ model.EvidenceSnapshot, rules model.ExclusionRules, g *topology.Graph) (map[string]string, error) {
	if g == nil {
		return nil, errors.New("topology graph is required for exposure strategy")
	}
	threshold := rules.MinExposureProbability
	if threshold == 0 {
		threshold = 1
	}
	if math.IsNaN(threshold) || threshold < 0 || threshold > 1 {
		return nil, fmt.Errorf("min_exposure_probability %v is outside [0,1]", rules.MinExposureProbability)
	}
	maxByService := map[string]float64{}
	for _, p := range plan.Perturbations {
		probs, err := g.Exposure(p.ServiceID, 1e-9, 500)
		if err != nil {
			return nil, err
		}
		for svc, v := range probs {
			if v > maxByService[svc] {
				maxByService[svc] = v
			}
		}
	}
	assign := planner.AssignmentMap(plan)
	out := map[string]string{}
	for unit, a := range assign {
		service := strings.SplitN(a.Stratum, "/", 2)[0]
		v := maxByService[service]
		if v >= threshold {
			out[unit] = fmt.Sprintf("topology exposure %.6f reaches threshold %.6f", v, threshold)
		}
	}
	return out, nil
}

// overlapPolicyUnits adapts the versioned contamination.Policy evaluator to
// the engine unit-excluder contract.
func overlapPolicyUnits(plan model.Plan, snapshot model.EvidenceSnapshot, rules model.ExclusionRules, g *topology.Graph) (map[string]string, error) {
	if g == nil {
		return nil, errors.New("topology graph is required for overlap-policy strategy")
	}
	exposures, err := (&contamination.Tracker{Graph: g}).Derive(plan, snapshot)
	if err != nil {
		return nil, err
	}
	decisions := contamination.Evaluate(exposures, contamination.Policy{
		MinimumProbability:    rules.MinExposureProbability,
		RejectAnyOverlap:      rules.RejectAnyOverlap,
		AllowSamePerturbation: rules.AllowSamePerturbation,
		RequireEvidence:       rules.RequireEvidence,
	})
	out := map[string]string{}
	for unit, d := range decisions {
		if !d.Usable {
			reason := d.Reason
			if reason == "" {
				reason = "contamination policy marked unit unusable"
			}
			out[unit] = "contamination policy excluded unit: " + reason
		}
	}
	return out, nil
}
