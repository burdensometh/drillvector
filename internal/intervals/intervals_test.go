package intervals

import (
	"drillvector/internal/model"
	"testing"
)

func TestPartitionAndSubtract(t *testing.T) {
	parts, err := Partition([]Tagged{{Window: model.Window{Start: 0, End: 10}, Tags: []string{"a"}, Weight: 1}, {Window: model.Window{Start: 5, End: 15}, Tags: []string{"b"}, Weight: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if len(parts) != 3 || parts[1].Weight != 3 || len(parts[1].Tags) != 2 {
		t.Fatalf("parts=%#v", parts)
	}
	left, err := Subtract(model.Window{Start: 0, End: 20}, []model.Window{{Start: 4, End: 8}, {Start: 7, End: 12}})
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 2 || left[0].End != 4 || left[1].Start != 12 {
		t.Fatalf("left=%#v", left)
	}
}
