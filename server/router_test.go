package server

import "testing"

func TestLoadRouter(t *testing.T) {
	r, err := LoadRouter("../rules/rules.yaml")
	if err != nil {
		t.Fatalf("LoadRouter: %v", err)
	}
	d, err := r.Decide("sub.google.com")
	if err != nil {
		t.Fatalf("Decide: %v", err)
	}
	if d.Strategy == "" {
		t.Fatalf("expected strategy")
	}
}
