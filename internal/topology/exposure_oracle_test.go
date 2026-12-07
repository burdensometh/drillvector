package topology_test

import (
	"math"
	"testing"

	"drillvector/internal/model"
	"drillvector/internal/topology"
	"drillvector/internal/workload"
)

// TestSmallGraphAgainstIndependentPathOracle checks every service value
// against workload.ExactAcyclicExposure, the independent simple-path
// enumeration oracle, on the canonical small checkout-shaped graph. On a
// DAG the worklist fixed point must reproduce the path-level union exactly
// (bit for bit, since both evaluate the same independent-edge products).
func TestSmallGraphAgainstIndependentPathOracle(t *testing.T) {
	services := []model.Service{
		{ID: "a", Zone: "z", Class: "api", Capacity: 10},
		{ID: "b", Zone: "z", Class: "api", Capacity: 10},
		{ID: "c", Zone: "z", Class: "db", Capacity: 10},
		{ID: "d", Zone: "z", Class: "db", Capacity: 10},
	}
	edges := []model.Dependency{
		{From: "a", To: "b", Weight: .5, SampleSize: 10},
		{From: "a", To: "c", Weight: .2, SampleSize: 10},
		{From: "b", To: "c", Weight: .5, SampleSize: 10},
		{From: "b", To: "d", Weight: .1, SampleSize: 10},
	}
	g, err := topology.New(services, edges, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range g.Services() {
		got, err := g.Exposure(target.ID, 1e-12, 1000)
		if err != nil {
			t.Fatal(err)
		}
		batch, err := g.ExposureBatch([]string{target.ID}, 1e-12, 1000)
		if err != nil {
			t.Fatal(err)
		}
		for _, source := range g.Services() {
			oracle, err := workload.ExactAcyclicExposure(g, source.ID, target.ID)
			if err != nil {
				t.Fatal(err)
			}
			if math.Abs(got[source.ID]-oracle) > 0 {
				t.Fatalf("target=%s source=%s: fixed point %.18g != path oracle %.18g", target.ID, source.ID, got[source.ID], oracle)
			}
			if batch[0][source.ID] != got[source.ID] {
				t.Fatalf("target=%s source=%s: batch %v != single %v", target.ID, source.ID, batch[0][source.ID], got[source.ID])
			}
		}
	}
}
