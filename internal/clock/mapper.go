package clock

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"

	"drillvector/internal/model"
)

type Anchor struct {
	Source     string `json:"source"`
	Mono       int64  `json:"mono"`
	Wall       int64  `json:"wall"`
	Error      int64  `json:"error"`
	ObservedAt int64  `json:"observed_at"`
}
type Bound struct {
	Earliest     int64  `json:"earliest"`
	Latest       int64  `json:"latest"`
	Version      int64  `json:"version"`
	Left         Anchor `json:"left"`
	Right        Anchor `json:"right"`
	Extrapolated bool   `json:"extrapolated"`
}
type Version struct {
	ID        int64               `json:"id"`
	Digest    string              `json:"digest"`
	Anchors   map[string][]Anchor `json:"anchors"`
	CreatedAt int64               `json:"created_at"`
}

type Mapper struct {
	mu       sync.RWMutex
	versions []Version
}

func New() *Mapper { return &Mapper{} }

func validateAnchor(a Anchor) error {
	if a.Source == "" {
		return errors.New("anchor source is required")
	}
	if a.Error < 0 {
		return errors.New("anchor error is negative")
	}
	if a.Mono <= 0 || a.Wall <= 0 {
		return errors.New("anchor clocks must be positive")
	}
	return nil
}

func (m *Mapper) Add(anchors []Anchor, createdAt int64) (Version, error) {
	if len(anchors) == 0 {
		return Version{}, errors.New("anchors are required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var base map[string][]Anchor
	if len(m.versions) > 0 {
		base = copyAnchors(m.versions[len(m.versions)-1].Anchors)
	} else {
		base = map[string][]Anchor{}
	}
	for _, a := range anchors {
		if err := validateAnchor(a); err != nil {
			return Version{}, err
		}
		list := base[a.Source]
		for _, old := range list {
			if old.Mono == a.Mono {
				if old.Wall != a.Wall || old.Error != a.Error {
					return Version{}, fmt.Errorf("source %s mono %d conflicts", a.Source, a.Mono)
				}
				goto next
			}
		}
		list = append(list, a)
		sort.Slice(list, func(i, j int) bool { return list[i].Mono < list[j].Mono })
		if err := validateSeries(list); err != nil {
			return Version{}, fmt.Errorf("source %s: %w", a.Source, err)
		}
		base[a.Source] = list
	next:
	}
	id := int64(len(m.versions) + 1)
	digest, _ := model.CanonicalDigest(base)
	v := Version{ID: id, Digest: digest, Anchors: base, CreatedAt: createdAt}
	if len(m.versions) > 0 && m.versions[len(m.versions)-1].Digest == digest {
		return m.versions[len(m.versions)-1], nil
	}
	m.versions = append(m.versions, v)
	return v, nil
}

func validateSeries(a []Anchor) error {
	for i := 1; i < len(a); i++ {
		if a[i].Mono <= a[i-1].Mono {
			return errors.New("monotonic clock does not increase")
		}
		loPrev := a[i-1].Wall - a[i-1].Error
		hiPrev := a[i-1].Wall + a[i-1].Error
		lo := a[i].Wall - a[i].Error
		hi := a[i].Wall + a[i].Error
		if hi < loPrev {
			return errors.New("wall bounds move backwards")
		}
		if lo < hiPrev && a[i].Wall < a[i-1].Wall {
			return errors.New("anchor uncertainty permits reversed wall time")
		}
	}
	return nil
}

func copyAnchors(in map[string][]Anchor) map[string][]Anchor {
	out := make(map[string][]Anchor, len(in))
	for k, v := range in {
		out[k] = append([]Anchor(nil), v...)
	}
	return out
}

func (m *Mapper) Version(id int64) (Version, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if id == 0 && len(m.versions) > 0 {
		return m.versions[len(m.versions)-1], true
	}
	if id < 1 || int(id) > len(m.versions) {
		return Version{}, false
	}
	return m.versions[id-1], true
}

func (m *Mapper) Map(version int64, source string, mono int64) (Bound, error) {
	v, ok := m.Version(version)
	if !ok {
		return Bound{}, fmt.Errorf("clock version %d unavailable", version)
	}
	a := v.Anchors[source]
	if len(a) < 2 {
		return Bound{}, fmt.Errorf("source %s has fewer than two anchors", source)
	}
	idx := sort.Search(len(a), func(i int) bool { return a[i].Mono >= mono })
	var left, right Anchor
	extrapolated := false
	switch {
	case idx == 0:
		left = a[0]
		right = a[1]
		extrapolated = true
	case idx == len(a):
		left = a[len(a)-2]
		right = a[len(a)-1]
		extrapolated = true
	default:
		left = a[idx-1]
		right = a[idx]
	}
	span := right.Mono - left.Mono
	if span <= 0 {
		return Bound{}, errors.New("invalid anchor span")
	}
	fraction := float64(mono-left.Mono) / float64(span)
	wall := float64(left.Wall) + fraction*float64(right.Wall-left.Wall)
	errorBound := float64(left.Error) + (float64(right.Error-left.Error) * fraction)
	if errorBound < 0 {
		errorBound = math.Max(float64(left.Error), float64(right.Error))
	}
	if extrapolated {
		distance := math.Min(math.Abs(float64(mono-left.Mono)), math.Abs(float64(mono-right.Mono)))
		errorBound += distance * .001
	}
	center := int64(math.Round(wall))
	radius := int64(math.Ceil(errorBound))
	return Bound{Earliest: center - radius, Latest: center + radius, Version: v.ID, Left: left, Right: right, Extrapolated: extrapolated}, nil
}

func Compare(a, b Bound) (order int, decidable bool) {
	if a.Latest < b.Earliest {
		return -1, true
	}
	if b.Latest < a.Earliest {
		return 1, true
	}
	if a.Earliest == a.Latest && b.Earliest == b.Latest && a.Earliest == b.Earliest {
		return 0, true
	}
	return 0, false
}

func Width(b Bound) int64 {
	if b.Latest < b.Earliest {
		return 0
	}
	return b.Latest - b.Earliest
}
func (m *Mapper) Versions() []Version {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Version, len(m.versions))
	for i, v := range m.versions {
		v.Anchors = copyAnchors(v.Anchors)
		out[i] = v
	}
	return out
}

func (m *Mapper) Improved(oldID, newID int64, source string, points []int64) (bool, error) {
	old, ok := m.Version(oldID)
	if !ok {
		return false, errors.New("old version unavailable")
	}
	newV, ok := m.Version(newID)
	if !ok {
		return false, errors.New("new version unavailable")
	}
	if len(old.Anchors[source]) < 2 || len(newV.Anchors[source]) < 2 {
		return false, errors.New("source lacks anchors")
	}
	strict := false
	for _, p := range points {
		a, err := m.Map(oldID, source, p)
		if err != nil {
			return false, err
		}
		b, err := m.Map(newID, source, p)
		if err != nil {
			return false, err
		}
		if Width(b) > Width(a) {
			return false, nil
		}
		if Width(b) < Width(a) {
			strict = true
		}
	}
	return strict, nil
}
