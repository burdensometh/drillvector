package clock

import "testing"

func TestVersionedMapping(t *testing.T) {
	m := New()
	v1, err := m.Add([]Anchor{{Source: "cpu0", Mono: 100, Wall: 1000, Error: 10}, {Source: "cpu0", Mono: 200, Wall: 1100, Error: 10}}, 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := m.Map(v1.ID, "cpu0", 150)
	if err != nil {
		t.Fatal(err)
	}
	if b.Earliest != 1040 || b.Latest != 1060 {
		t.Fatalf("bound=%#v", b)
	}
	v2, err := m.Add([]Anchor{{Source: "cpu0", Mono: 150, Wall: 1050, Error: 1}}, 2)
	if err != nil {
		t.Fatal(err)
	}
	ok, err := m.Improved(v1.ID, v2.ID, "cpu0", []int64{150})
	if err != nil || !ok {
		t.Fatalf("improved=%v err=%v", ok, err)
	}
}
func TestConflictingAnchorRejected(t *testing.T) {
	m := New()
	m.Add([]Anchor{{Source: "s", Mono: 1, Wall: 10}, {Source: "s", Mono: 2, Wall: 20}}, 1)
	if _, err := m.Add([]Anchor{{Source: "s", Mono: 1, Wall: 11}}, 2); err == nil {
		t.Fatal("expected conflict")
	}
}
func TestAmbiguousCompare(t *testing.T) {
	a := Bound{Earliest: 1, Latest: 5}
	b := Bound{Earliest: 4, Latest: 8}
	if _, ok := Compare(a, b); ok {
		t.Fatal("overlap should be ambiguous")
	}
}
