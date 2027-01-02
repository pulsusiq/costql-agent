package provider

import "testing"

func TestScopeKey(t *testing.T) {
	scope := ScopeKey{Parts: []string{"A", "202611", "2026-11-15"}}
	if got := scope.String(); got != "A|202611|2026-11-15" {
		t.Error(got)
	}
}
