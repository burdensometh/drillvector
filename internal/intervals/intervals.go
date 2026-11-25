package intervals

import (
	"errors"
	"fmt"
	"sort"

	"drillvector/internal/model"
)

type Tagged struct {
	Window model.Window `json:"window"`
	Tags   []string     `json:"tags"`
	Weight float64      `json:"weight"`
}

func normalizeTags(in []string) []string {
	seen := map[string]bool{}
	for _, v := range in {
		if v != "" {
			seen[v] = true
		}
	}
	out := make([]string, 0, len(seen))
	for v := range seen {
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}

func Validate(in []Tagged) error {
	for i, x := range in {
		if !x.Window.Valid() {
			return fmt.Errorf("interval %d is empty", i)
		}
		if x.Weight < 0 {
			return fmt.Errorf("interval %d has negative weight", i)
		}
	}
	return nil
}

func Intersect(a, b model.Window) (model.Window, bool) {
	w := model.Window{Start: max(a.Start, b.Start), End: min(a.End, b.End)}
	return w, w.Valid()
}

func Clip(in []Tagged, bounds model.Window) []Tagged {
	var out []Tagged
	for _, x := range in {
		if w, ok := Intersect(x.Window, bounds); ok {
			x.Window = w
			x.Tags = normalizeTags(x.Tags)
			out = append(out, x)
		}
	}
	return out
}

// Partition returns disjoint half-open cells at every input boundary. Tags are
// unioned and Weight is summed for all intervals covering a cell.
func Partition(in []Tagged) ([]Tagged, error) {
	if err := Validate(in); err != nil {
		return nil, err
	}
	if len(in) == 0 {
		return nil, nil
	}
	points := make([]int64, 0, len(in)*2)
	for _, x := range in {
		points = append(points, x.Window.Start, x.Window.End)
	}
	sort.Slice(points, func(i, j int) bool { return points[i] < points[j] })
	uniq := points[:0]
	for _, p := range points {
		if len(uniq) == 0 || uniq[len(uniq)-1] != p {
			uniq = append(uniq, p)
		}
	}
	var out []Tagged
	for i := 0; i+1 < len(uniq); i++ {
		w := model.Window{Start: uniq[i], End: uniq[i+1]}
		if !w.Valid() {
			continue
		}
		var tags []string
		weight := 0.0
		covered := false
		for _, x := range in {
			if x.Window.Start <= w.Start && x.Window.End >= w.End {
				covered = true
				tags = append(tags, x.Tags...)
				weight += x.Weight
			}
		}
		if covered {
			out = append(out, Tagged{Window: w, Tags: normalizeTags(tags), Weight: weight})
		}
	}
	return mergeAdjacent(out), nil
}

func mergeAdjacent(in []Tagged) []Tagged {
	if len(in) < 2 {
		return in
	}
	out := []Tagged{in[0]}
	for _, x := range in[1:] {
		last := &out[len(out)-1]
		if last.Window.End == x.Window.Start && last.Weight == x.Weight && equalStrings(last.Tags, x.Tags) {
			last.Window.End = x.Window.End
		} else {
			out = append(out, x)
		}
	}
	return out
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func Union(windows []model.Window) ([]model.Window, error) {
	tagged := make([]Tagged, 0, len(windows))
	for _, w := range windows {
		tagged = append(tagged, Tagged{Window: w, Weight: 1})
	}
	parts, err := Partition(tagged)
	if err != nil {
		return nil, err
	}
	out := make([]model.Window, 0, len(parts))
	for _, p := range parts {
		if len(out) > 0 && out[len(out)-1].End == p.Window.Start {
			out[len(out)-1].End = p.Window.End
		} else {
			out = append(out, p.Window)
		}
	}
	return out, nil
}

func Subtract(base model.Window, cuts []model.Window) ([]model.Window, error) {
	if !base.Valid() {
		return nil, errors.New("base interval is empty")
	}
	u, err := Union(cuts)
	if err != nil {
		return nil, err
	}
	cursor := base.Start
	var out []model.Window
	for _, c := range u {
		w, ok := Intersect(c, base)
		if !ok {
			continue
		}
		if cursor < w.Start {
			out = append(out, model.Window{Start: cursor, End: w.Start})
		}
		if w.End > cursor {
			cursor = w.End
		}
		if cursor >= base.End {
			break
		}
	}
	if cursor < base.End {
		out = append(out, model.Window{Start: cursor, End: base.End})
	}
	return out, nil
}

func Total(windows []model.Window) (int64, error) {
	u, err := Union(windows)
	if err != nil {
		return 0, err
	}
	var n int64
	for _, w := range u {
		n += w.End - w.Start
	}
	return n, nil
}

func Coverage(base model.Window, windows []model.Window) (float64, error) {
	if !base.Valid() {
		return 0, errors.New("base interval is empty")
	}
	var clipped []model.Window
	for _, w := range windows {
		if x, ok := Intersect(base, w); ok {
			clipped = append(clipped, x)
		}
	}
	n, err := Total(clipped)
	if err != nil {
		return 0, err
	}
	return float64(n) / float64(base.End-base.Start), nil
}

func ContainsAll(outer model.Window, inner []model.Window) bool {
	for _, w := range inner {
		if w.Start < outer.Start || w.End > outer.End || !w.Valid() {
			return false
		}
	}
	return true
}

func Gaps(base model.Window, observed []model.Window) ([]model.Window, error) {
	return Subtract(base, observed)
}

func OverlapCount(in []Tagged) ([]Tagged, error) {
	parts, err := Partition(in)
	if err != nil {
		return nil, err
	}
	for i := range parts {
		parts[i].Tags = []string{fmt.Sprintf("count:%d", len(parts[i].Tags))}
	}
	return parts, nil
}

func max(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
func min(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
