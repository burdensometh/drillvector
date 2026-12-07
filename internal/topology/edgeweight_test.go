package topology

import (
	"testing"

	"drillvector/internal/model"
)

// TestZeroWeightInCycleIsExactZero places a zero-weight edge inside a cycle
// and pins the baseline semantics: its product contributes nothing and no
// iteration residue appears, on both the worklist solver and the legacy
// Jacobi reference.
func TestZeroWeightInCycleIsExactZero(t *testing.T) {
	g, err := New(
		[]model.Service{
			{ID: "a", Zone: "z", Class: "api", Capacity: 1},
			{ID: "b", Zone: "z", Class: "api", Capacity: 1},
		},
		[]model.Dependency{
			{From: "a", To: "b", Weight: .5, SampleSize: 1},
			{From: "b", To: "a", Weight: 0, SampleSize: 1},
		}, 1)
	if err != nil {
		t.Fatal(err)
	}
	x, err := g.Exposure("a", 1e-12, 500)
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := legacyJacobi(g, "a", 1e-12, 500)
	if err != nil {
		t.Fatal(err)
	}
	if x["a"] != 1 || x["b"] != 0 {
		t.Fatalf("worklist exposure=%v want a=1 b=0", x)
	}
	if legacy["b"] != 0 || x["b"] != legacy["b"] {
		t.Fatalf("zero-weight cycle mismatch: worklist=%v legacy=%v", x, legacy)
	}
}
