package provider

import (
	"slices"
	"testing"
)

func TestScopeKey(t *testing.T) {
	scope := ScopeKey{Parts: []string{"A", "202611", "2026-11-15"}}
	if got := scope.String(); got != "A|202611|2026-11-15" || scope.Bill() != "202611" || scope.Day() != "2026-11-15" {
		t.Errorf("%s: bill %s, day %s", got, scope.Bill(), scope.Day())
	}
	if got := ParseScope("A|202611|2026-11-15"); !slices.Equal(got.Parts, scope.Parts) {
		t.Errorf("read %v", got)
	}
	if got := ParseScope("A").Day(); got != "" {
		t.Errorf("a scope of one part has the day %q", got)
	}
}
