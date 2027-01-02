//go:build e2e

// Package e2e runs the agent against a PulsusDB with cost retention set, named
// by COSTQL_AGENT_E2E_URL. Each run has tenants of its own.
package e2e

import (
	"crypto/rand"
	"os"
	"strings"
	"testing"

	"github.com/pulsusiq/costql-agent/internal/pulsustest"
)

// pulsusDB is the address of the PulsusDB; without it the tests fail.
func pulsusDB(t *testing.T) string {
	t.Helper()
	address := os.Getenv("COSTQL_AGENT_E2E_URL")
	if address == "" {
		t.Fatal("COSTQL_AGENT_E2E_URL names no PulsusDB")
	}
	return strings.TrimRight(address, "/")
}

// newTenant is a tenant that no test has used.
func newTenant() string { return "agent-e2e-" + strings.ToLower(rand.Text()) }

// TestContract: PulsusDB answers the table as the stand-in does.
func TestContract(t *testing.T) { pulsustest.RunExchanges(t, pulsusDB(t), newTenant()) }
