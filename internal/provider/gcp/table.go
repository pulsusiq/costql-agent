package gcp

import (
	"cmp"
	"slices"
	"strings"
)

// Each table is read through lookup. Its last row is for what none of the others matches.

// lookup is the first row that matches, or the last with known false.
func lookup[R any](rows []R, matches func(R) bool) (row R, known bool) {
	last := len(rows) - 1
	if i := slices.IndexFunc(rows[:last], matches); i >= 0 {
		return rows[i], true
	}
	return rows[last], false
}

// serviceRow gives the services whose name begins with start, and of them the
// SKUs whose description has text, a category of FOCUS.
type serviceRow struct{ start, text, category string }

// services is design §6.5's first table, the longest start first.
var services = func() []serviceRow {
	rows := []serviceRow{{"App Engine", "Datastore", "Databases"}, {"App Engine", "Firestore", "Databases"}}
	for category, starts := range map[string][]string{
		"Compute":                   {"Compute Engine", "Kubernetes Engine", "Cloud Run", "Cloud Run functions", "Cloud Functions", "App Engine", "Batch"},
		"Developer Tools":           {"Cloud Build", "Cloud Deploy", "Artifact Registry", "Cloud Source Repositories", "Source Repository"},
		"Storage":                   {"Cloud Storage", "Filestore", "Cloud Filestore"},
		"Databases":                 {"Cloud SQL", "AlloyDB", "Spanner", "Cloud Spanner", "Bigtable", "Cloud Bigtable",
			"Firestore", "Cloud Firestore", "Memorystore", "Cloud Memorystore"},
		"Analytics":                 {"BigQuery", "Dataflow", "Cloud Dataflow"},
		"Integration":               {"Pub/Sub", "Cloud Pub/Sub", "Cloud Tasks", "Cloud Scheduler", "Workflows", "Eventarc", "Cloud Data Fusion"},
		"AI and Machine Learning":   {"Vertex AI", "Gemini API"},
		"Networking":                {"Networking", "Cloud DNS", "Cloud CDN", "Cloud Load Balancing"},
		"Management and Governance": {"Cloud Logging", "Cloud Monitoring", "Stackdriver"},
		"Security":                  {"Security Command Center", "Secret Manager", "Cloud KMS", "Cloud Key Management Service"},
		"Identity":                  {"Managed Microsoft AD", "Identity Platform"},
	} {
		for _, start := range starts {
			rows = append(rows, serviceRow{start, "", category})
		}
	}
	slices.SortFunc(rows, func(one, other serviceRow) int {
		return cmp.Or(len(other.start)-len(one.start), len(other.text)-len(one.text), strings.Compare(one.start, other.start), strings.Compare(one.text, other.text))
	})
	return append(rows, serviceRow{"", "", "Other"})
}()

func serviceOf(service, sku string) (row serviceRow, known bool) {
	return lookup(services, func(row serviceRow) bool {
		return strings.HasPrefix(service, row.start) && strings.Contains(sku, row.text)
	})
}

// adjustmentRow is what an adjustment's type makes of its line.
type adjustmentRow struct {
	kind       string
	category   string // of the line when it is no correction
	correction bool
}

var adjustments = []adjustmentRow{
	{kind: "USAGE_CORRECTION", correction: true},
	{kind: "PRICE_CORRECTION", correction: true},
	{kind: "METADATA_CORRECTION", correction: true},
	{kind: "GOODWILL", category: "Credit"},
	{kind: "SALES_BASED_GOODWILL", category: "Credit"},
	{kind: "SLA_VIOLATION", category: "Credit"},
	{kind: "GENERAL_ADJUSTMENT", category: "Adjustment"},
	{kind: "BALANCE_TRANSFER", category: "Adjustment"},
	{kind: "ACCOUNT_CLOSURE", category: "Adjustment"},
	{category: "Adjustment"},
}

const googleCloud = "Google Cloud"

// sellerRow says who stands behind a line: whether its provider is the seller that the line names, its host and who bills it.
type sellerRow struct {
	transaction, publisher string // "*" is any
	sold                   bool
	host, issuer           string
}

var sellers = []sellerRow{
	{"GOOGLE", "*", false, googleCloud, googleCloud},
	{"", "GOOGLE", false, googleCloud, googleCloud},
	{"", "", false, googleCloud, googleCloud},
	{"", "PARTNER", true, "", ""},
	{"THIRD_PARTY_RESELLER", "*", true, "", googleCloud},
	{"THIRD_PARTY_AGENCY", "*", true, "", ""},
	{"*", "*", true, "", ""},
}

func fits(pattern, value string) bool { return pattern == "*" || pattern == value }

// dynamic are the words of a SKU whose price follows the market.
var dynamic = []string{"Spot", "Preemptible"}
