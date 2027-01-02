package gcp

import (
	"log/slog"
	"maps"
	"slices"
	"strings"

	"github.com/pulsusiq/costql-agent/internal/provider"
)

// known are the values that the conversion has been written for, of the columns that no table maps.
var known = map[string][]string{
	"cost_type": {"regular", "tax", "adjustment", "rounding_error"},
	"credits": {"FREE_TIER", "DISCOUNT", "SPENDING_BASED_DISCOUNT", "RESELLER_MARGIN", "SUSTAINED_USAGE_DISCOUNT", "SUBSCRIPTION_BENEFIT",
		"COMMITTED_USAGE_DISCOUNT", "COMMITTED_USAGE_DISCOUNT_DOLLAR_BASE", "FEE_UTILIZATION_OFFSET", "PROMOTION", "CREDIT_TYPE_UNSPECIFIED"},
	"usage_unit": {"seconds", "byte-seconds", "bytes", "gibibyte", "requests", "count"},
	"pricing_unit": {"second", "minute", "hour", "month", "byte", "mebibyte", "gibibyte", "tebibyte",
		"gibibyte hour", "gibibyte day", "gibibyte month", "tebibyte month", "requests", "count"},
}

// unknowns counts the values that neither a table nor known has, by column,
// with the place of the first. The value itself is kept nowhere: it is the bill's.
type unknowns map[string]*unknown

type unknown struct {
	count uint64
	first provider.ScopeKey
	row   uint64
}

func (u unknowns) add(column string, scope provider.ScopeKey, row uint64) {
	if u[column] == nil {
		u[column] = &unknown{first: scope, row: row}
	}
	u[column].count++
}

func (u unknowns) log(log *slog.Logger) {
	for _, column := range slices.Sorted(maps.Keys(u)) {
		log.Warn("unknown value", "column", column, "count", u[column].count,
			"day", u[column].first.Day(), "bill", u[column].first.Bill(), "row_ordinal", u[column].row)
	}
}

// isKnown says whether known lists a value; an empty one is none.
func isKnown(column, value string) bool {
	return strings.TrimSpace(value) == "" || slices.Contains(known[column], value)
}
