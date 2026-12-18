package push

import "github.com/pulsusiq/costql-agent/internal/focus"

// ProductionID is a production delivery's ID.
func ProductionID(source string, dataset focus.Dataset, scope []string, seq []uint64) string {
	return ""
}

// ValidationID is a validation import's ID (A13).
func ValidationID(source string, dataset focus.Dataset, scope []string, seq []uint64, manifestSHA, contentHash string) string {
	return ""
}
