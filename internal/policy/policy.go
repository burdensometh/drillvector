package policy

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"

	"drillvector/internal/model"
)

type Rule struct {
	ID                   string  `json:"id"`
	Metric               string  `json:"metric"`
	MinimumSamples       int     `json:"minimum_samples"`
	MinimumControl       int     `json:"minimum_control"`
	MaximumContamination float64 `json:"maximum_contamination"`
	Confidence           float64 `json:"confidence"`
	MaximumIntervalWidth float64 `json:"maximum_interval_width"`
	AllowZeroCrossing    bool    `json:"allow_zero_crossing"`
	EffectiveFrom        int64   `json:"effective_from"`
	EffectiveUntil       int64   `json:"effective_until,omitempty"`
}
type Version struct {
	Generation int64  `json:"generation"`
	Rules      []Rule `json:"rules"`
	Digest     string `json:"digest"`
	CreatedAt  int64  `json:"created_at"`
}
type Verdict struct {
	RuleID            string   `json:"rule_id"`
	Accepted          bool     `json:"accepted"`
	Reasons           []string `json:"reasons"`
	PolicyGeneration  int64    `json:"policy_generation"`
	PolicyDigest      string   `json:"policy_digest"`
	AttributionDigest string   `json:"attribution_digest"`
}
type Registry struct {
	mu       sync.RWMutex
	versions []Version
}

func NewRegistry() *Registry { return &Registry{} }

func validateRule(r Rule) error {
	if r.ID == "" || r.Metric == "" {
		return errors.New("rule id and metric are required")
	}
	if r.MinimumSamples < 1 || r.MinimumControl < 1 {
		return errors.New("sample limits must be positive")
	}
	if r.MaximumContamination < 0 || r.MaximumContamination > 1 {
		return errors.New("contamination limit is outside [0,1]")
	}
	if r.Confidence <= 0 || r.Confidence >= 1 {
		return errors.New("confidence is outside (0,1)")
	}
	if r.MaximumIntervalWidth <= 0 || math.IsNaN(r.MaximumIntervalWidth) {
		return errors.New("interval width must be positive")
	}
	if r.EffectiveUntil > 0 && r.EffectiveUntil <= r.EffectiveFrom {
		return errors.New("rule effective interval is empty")
	}
	return nil
}

func (r *Registry) Publish(rules []Rule, at int64) (Version, error) {
	if len(rules) == 0 {
		return Version{}, errors.New("rules are required")
	}
	copyRules := append([]Rule(nil), rules...)
	sort.Slice(copyRules, func(i, j int) bool { return copyRules[i].ID < copyRules[j].ID })
	seen := map[string]bool{}
	for _, x := range copyRules {
		if err := validateRule(x); err != nil {
			return Version{}, fmt.Errorf("rule %s: %w", x.ID, err)
		}
		if seen[x.ID] {
			return Version{}, fmt.Errorf("duplicate rule %s", x.ID)
		}
		seen[x.ID] = true
	}
	digest, _ := model.CanonicalDigest(copyRules)
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.versions) > 0 && r.versions[len(r.versions)-1].Digest == digest {
		return r.versions[len(r.versions)-1], nil
	}
	v := Version{Generation: int64(len(r.versions) + 1), Rules: copyRules, Digest: digest, CreatedAt: at}
	r.versions = append(r.versions, v)
	return v, nil
}

func (r *Registry) Get(generation int64) (Version, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if generation == 0 && len(r.versions) > 0 {
		return r.versions[len(r.versions)-1], true
	}
	if generation < 1 || int(generation) > len(r.versions) {
		return Version{}, false
	}
	v := r.versions[generation-1]
	v.Rules = append([]Rule(nil), v.Rules...)
	return v, true
}

func Select(v Version, metric string, at int64) (Rule, error) {
	var matches []Rule
	for _, r := range v.Rules {
		if r.Metric == metric && at >= r.EffectiveFrom && (r.EffectiveUntil == 0 || at < r.EffectiveUntil) {
			matches = append(matches, r)
		}
	}
	if len(matches) == 0 {
		return Rule{}, fmt.Errorf("no rule for metric %s at %d", metric, at)
	}
	sort.Slice(matches, func(i, j int) bool {
		if matches[i].EffectiveFrom != matches[j].EffectiveFrom {
			return matches[i].EffectiveFrom > matches[j].EffectiveFrom
		}
		return matches[i].ID < matches[j].ID
	})
	if len(matches) > 1 && matches[0].EffectiveFrom == matches[1].EffectiveFrom {
		return Rule{}, errors.New("policy selection is ambiguous")
	}
	return matches[0], nil
}

func Evaluate(v Version, rule Rule, a model.Attribution) Verdict {
	verdict := Verdict{RuleID: rule.ID, Accepted: true, PolicyGeneration: v.Generation, PolicyDigest: v.Digest, AttributionDigest: a.Digest}
	samples, control, rejected := 0, 0, 0
	for _, b := range a.Buckets {
		if b.Contaminated {
			rejected++
			continue
		}
		samples += b.TreatmentN + b.ControlN
		control += b.ControlN
	}
	total := len(a.Buckets)
	contamination := 0.0
	if total > 0 {
		contamination = float64(rejected) / float64(total)
	}
	if a.Metric != rule.Metric {
		verdict.Reasons = append(verdict.Reasons, "attribution metric does not match policy")
	}
	if samples < rule.MinimumSamples {
		verdict.Reasons = append(verdict.Reasons, fmt.Sprintf("samples %d below %d", samples, rule.MinimumSamples))
	}
	if control < rule.MinimumControl {
		verdict.Reasons = append(verdict.Reasons, fmt.Sprintf("control samples %d below %d", control, rule.MinimumControl))
	}
	if contamination > rule.MaximumContamination {
		verdict.Reasons = append(verdict.Reasons, fmt.Sprintf("contamination %.6f exceeds %.6f", contamination, rule.MaximumContamination))
	}
	if math.Abs(a.Interval.Level-rule.Confidence) > 1e-9 {
		verdict.Reasons = append(verdict.Reasons, "confidence level does not match policy")
	}
	if a.Interval.Upper-a.Interval.Lower > rule.MaximumIntervalWidth {
		verdict.Reasons = append(verdict.Reasons, "confidence interval is too wide")
	}
	if !rule.AllowZeroCrossing && a.Interval.Lower <= 0 && a.Interval.Upper >= 0 {
		verdict.Reasons = append(verdict.Reasons, "confidence interval crosses zero")
	}
	if len(verdict.Reasons) > 0 {
		verdict.Accepted = false
	}
	sort.Strings(verdict.Reasons)
	return verdict
}

func (r *Registry) Versions() []Version {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Version, len(r.versions))
	copy(out, r.versions)
	for i := range out {
		out[i].Rules = append([]Rule(nil), out[i].Rules...)
	}
	return out
}
