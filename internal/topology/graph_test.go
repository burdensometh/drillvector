package topology

import (
	"math"
	"testing"

	"drillvector/internal/model"
)

func testGraph(t *testing.T) *Graph {
	t.Helper()
	g, err := New([]model.Service{{ID: "a", Zone: "z", Class: "api", Capacity: 10}, {ID: "b", Zone: "z", Class: "api", Capacity: 10}, {ID: "c", Zone: "z", Class: "db", Capacity: 10}}, []model.Dependency{{From: "a", To: "b", Weight: .5, SampleSize: 10}, {From: "a", To: "c", Weight: .2, SampleSize: 10}, {From: "b", To: "c", Weight: .5, SampleSize: 10}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestRevisionRoundTrip(t *testing.T) {
	g := testGraph(t)
	copy, err := FromSnapshot(g.Snapshot())
	if err != nil {
		t.Fatal(err)
	}
	if copy.Revision() != g.Revision() {
		t.Fatalf("revision changed")
	}
	if len(copy.Edges()) != 3 {
		t.Fatalf("edges=%d", len(copy.Edges()))
	}
}
func TestExposure(t *testing.T) {
	g := testGraph(t)
	x, err := g.Exposure("c", 1e-12, 100)
	if err != nil {
		t.Fatal(err)
	}
	want := 1 - (1-.2)*(1-.5*.5)
	if math.Abs(x["a"]-want) > 1e-9 {
		t.Fatalf("exposure=%f want=%f", x["a"], want)
	}
	if x["c"] != 1 {
		t.Fatalf("target exposure=%f", x["c"])
	}
}
func TestCatalogImmutableRevisions(t *testing.T) {
	c := NewCatalog()
	g := testGraph(t)
	r, err := c.Add(g)
	if err != nil {
		t.Fatal(err)
	}
	loaded, ok := c.Get(r)
	if !ok || loaded.Revision() != r {
		t.Fatal("missing revision")
	}
	if len(c.Revisions()) != 1 {
		t.Fatal("wrong revision count")
	}
}
func TestRejectWeightOverflow(t *testing.T) {
	g := testGraph(t)
	g.out["a"] = append(g.out["a"], model.Dependency{From: "a", To: "b", Weight: .4})
	if g.ValidateTraffic() == nil {
		t.Fatal("expected overflow")
	}
}
