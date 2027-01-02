package pulsustest

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pulsusiq/costql-agent/internal/dec"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/parquet"
)

// Exchange is one request and what PulsusDB answers. {name} in a path is the
// import that the exchange Keep: name was answered with.
type Exchange struct {
	Name   string
	Method string
	Path   string
	Body   []byte
	Status int
	Fields map[string]string // the JSON text of fields of the answer
	Keep   string
	Settle bool // ask again while the import is committed or validated
}

// GoogleManifest is the manifest of a Google source (design §6.6).
//
//go:embed google_manifest.json
var GoogleManifest []byte

// The sources of the table: one is sent by day, the other is not.
const (
	ByDaySource = "contract-by-day"
	WholeSource = "contract-whole"

	contractAccount = "0A0A0A-0A0A0A-0A0A0A"
	byDayPath       = "/api/v1/cost/sources/" + ByDaySource
	wholePath       = "/api/v1/cost/sources/" + WholeSource
	wholeManifest   = `{"mapping_version":1,"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":["export_time_us"]}`
)

// contractRow is a line of 15 November at 10:00 on November's bill, over every FOCUS 1.5 column.
func contractRow(cost string, withCategory bool) focus.Row {
	hour := time.Date(2026, 11, 15, 10, 0, 0, 0, time.UTC)
	times := map[string]time.Time{"ChargePeriodStart": hour, "ChargePeriodEnd": hour.Add(time.Hour),
		"BillingPeriodStart": time.Date(2026, 11, 1, 7, 0, 0, 0, time.UTC), "BillingPeriodEnd": time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)}
	texts := map[string]string{"BillingAccountId": contractAccount, "BillingAccountType": "Billing Account", "BillingCurrency": "USD",
		"ChargeCategory": "Usage", "ChargeFrequency": "Usage-Based", "PricingCurrency": "USD", "ServiceName": "Compute Engine",
		"ServiceProviderName": "Google Cloud", "InvoiceIssuerName": "Google Cloud", "ServiceCategory": "Compute"}
	if !withCategory {
		delete(texts, "ServiceCategory")
	}
	amount, err := dec.Parse(cost)
	if err != nil {
		panic(err)
	}
	var row focus.Row
	for _, column := range focus.Columns15() {
		value := focus.Value{Null: true}
		if at, held := times[column.Name]; held {
			value = focus.Value{Micros: at.UnixMicro(), Text: focus.FormatMicros(at.UnixMicro())}
		} else if text, held := texts[column.Name]; held {
			value = focus.Value{Text: text}
		} else if column.Kind == focus.Decimal && !column.Nullable {
			value = focus.Value{Dec: amount, Text: amount.String()}
		}
		row = append(row, value)
	}
	return row
}

// contractBill is a delivery's parts, two lines each, and what its create declares of them.
type contractBill struct {
	parts [][]byte
	sum   *focus.Summary
}

func newContractBill(rows ...focus.Row) contractBill {
	bill := contractBill{sum: focus.NewSummary(focus.Columns15())}
	for lines := range slices.Chunk(rows, contractRowsPerPart) {
		var file bytes.Buffer
		writer := parquet.NewWriter(&file, focus.Columns15())
		for _, row := range lines {
			if err := bill.sum.Add(row); err != nil {
				panic(err)
			}
			if err := writer.Write(row); err != nil {
				panic(err)
			}
		}
		if err := writer.Close(); err != nil {
			panic(err)
		}
		bill.parts = append(bill.parts, file.Bytes())
	}
	return bill
}

const contractRowsPerPart = 2

// create is the create of the bill for a day; changes replace its fields, and a nil takes one away.
func (b contractBill) create(id, day, sequence string, changes map[string]any) []byte {
	totals := map[string]any{}
	for currency, sum := range b.sum.Totals() {
		totals[currency] = map[string]string{"billed": sum.Billed.String(), "effective": sum.Effective.String()}
	}
	fields := map[string]any{"delivery_id": id, "dataset": "CostAndUsage", "scope": []string{contractAccount, "202611", day},
		"source_read_at": "2027-01-02T11:35:00Z", "correction_style": "replacement", "sequence": json.RawMessage(sequence),
		"mapping_version": 1, "focus_version": "1.5", "format": "parquet", "rows_per_part": contractRowsPerPart,
		"part_count": len(b.parts), "row_count": b.sum.Rows(), "content_hash": b.sum.ContentHash(), "control_totals": totals}
	maps.Copy(fields, changes)
	for name, value := range fields {
		if value == nil {
			delete(fields, name)
		}
	}
	raw, err := json.Marshal(fields)
	if err != nil {
		panic(err)
	}
	return raw
}

// manifestWith is the Google manifest with one field set; nil takes it away.
func manifestWith(field string, value any) []byte {
	fields := map[string]any{}
	if err := json.Unmarshal(GoogleManifest, &fields); err != nil {
		panic(err)
	}
	fields[field] = value
	raw, err := json.Marshal(fields)
	if err != nil {
		panic(err)
	}
	return raw
}

// Exchanges is what the agent relies on PulsusDB for, in the order that it is asked.
var Exchanges = exchanges()

func exchanges() []Exchange {
	three := newContractBill(contractRow("1.25", true), contractRow("2", true), contractRow("-0.5", true))
	one := newContractBill(contractRow("7", true))
	faulty := newContractBill(contractRow("1", true), contractRow("2", false))
	empty := newContractBill()
	const (
		day, emptyDay, faultyDay, sumsDay, lateDay = "2026-11-15", "2026-11-16", "2026-11-17", "2026-11-18", "2026-11-19"

		sent, lower, later = `[1,1798864512329528,3]`, `[1,1798864512329527,3]`, `[1,1798864512329529,3]`
		none               = `[0,0,0]`
		creates            = byDayPath + "/imports"
	)
	source := func(id string) []byte {
		return fmt.Appendf(nil, `{"source_id":%q,"account_scope":[%q],"expected_coverage":{"datasets":["CostAndUsage"],"within_hours":24}}`, id, contractAccount)
	}
	refusedCreate := func(name, path string, changes map[string]any) Exchange {
		return Exchange{Name: name, Method: "POST", Path: path, Body: three.create("refused", day, sent, changes), Status: 400}
	}
	conflict := func(name string, body []byte, reason, active string) Exchange {
		return Exchange{Name: name, Method: "POST", Path: creates, Body: body, Status: 409,
			Fields: map[string]string{"state": `"quarantined"`, "reason": reason, "active_sequence": active}}
	}
	const staleSequence, sequenceConflict = `"stale_sequence"`, `"sequence_conflict"`
	create := func(name, keep string, status int, body []byte) Exchange {
		return Exchange{Name: name, Method: "POST", Path: creates, Body: body, Status: status, Keep: keep,
			Fields: map[string]string{"state": `"receiving"`, "active_sequence": "null"}}
	}
	part := func(name, keep string, number, status int, body []byte) Exchange {
		return Exchange{Name: name, Method: "PUT", Path: fmt.Sprintf("/api/v1/cost/imports/{%s}/parts/%d", keep, number), Body: body, Status: status}
	}
	commit := func(name, keep string, status int, fields map[string]string) Exchange {
		return Exchange{Name: name, Method: "POST", Path: "/api/v1/cost/imports/{" + keep + "}/commit", Status: status, Fields: fields}
	}
	settle := func(name, keep string, fields map[string]string) Exchange {
		return Exchange{Name: name, Method: "GET", Path: "/api/v1/cost/imports/{" + keep + "}", Status: 200, Settle: true, Fields: fields}
	}
	return []Exchange{
		{Name: "a source that is sent by day", Method: "POST", Path: "/api/v1/cost/sources", Body: source(ByDaySource), Status: 201},
		{Name: "another source", Method: "POST", Path: "/api/v1/cost/sources", Body: source(WholeSource), Status: 201},

		{Name: "the manifest", Method: "PUT", Path: byDayPath + "/manifests/1", Body: GoogleManifest, Status: 201},
		{Name: "the manifest again", Method: "PUT", Path: byDayPath + "/manifests/1", Body: GoogleManifest, Status: 200},
		{Name: "the manifest with another content", Method: "PUT", Path: byDayPath + "/manifests/1", Body: manifestWith("connector", "other"), Status: 409},
		{Name: "a lower manifest version", Method: "PUT", Path: byDayPath + "/manifests/0", Body: manifestWith("mapping_version", 0), Status: 409},
		{Name: "an unknown manifest field", Method: "PUT", Path: byDayPath + "/manifests/2", Body: manifestWith("colour", "red"), Status: 400},
		{Name: "features in a manifest", Method: "PUT", Path: byDayPath + "/manifests/2", Body: manifestWith("features", []string{}), Status: 400},
		{Name: "the other source's manifest", Method: "PUT", Path: wholePath + "/manifests/1", Body: []byte(wholeManifest), Status: 201},

		refusedCreate("a day without source_read_at", creates, map[string]any{"source_read_at": nil}),
		{Name: "source_read_at for a source that is not sent by day", Method: "POST", Path: wholePath + "/imports", Body: three.create("refused", day, `[1]`, nil), Status: 400},
		refusedCreate("source_failure", creates, map[string]any{"source_failure": "V1"}),
		refusedCreate("rows_per_part over a million", creates, map[string]any{"rows_per_part": 1_000_001, "part_count": 1}),

		create("a create", "bill", 201, three.create("bill", day, sent, nil)),
		create("the create again", "bill", 200, three.create("bill", day, sent, nil)),
		{Name: "the create with another content_hash", Method: "POST", Path: creates, Status: 409,
			Body:   three.create("bill", day, sent, map[string]any{"content_hash": one.sum.ContentHash()}),
			Fields: map[string]string{"import_id": "null", "state": `"quarantined"`, "reason": sequenceConflict, "active_sequence": "null"}},
		part("part 1", "bill", 1, 200, three.parts[0]),
		commit("a commit before part 2", "bill", 409, map[string]string{"missing_parts": "[2]"}),
		part("part 1 again", "bill", 1, 200, three.parts[0]),
		part("part 1 with other bytes", "bill", 1, 409, one.parts[0]),
		part("part 2", "bill", 2, 200, three.parts[1]),
		commit("the commit", "bill", 202, map[string]string{"state": `"committed"`, "active_sequence": "null"}),
		commit("the commit again", "bill", 202, nil),
		settle("the bill is published", "bill", map[string]string{"state": `"published"`, "reason": "null", "active_sequence": sent,
			"control_totals": `{"USD":{"billed":"2.750000000000","effective":"2.750000000000"}}`}),

		conflict("a lower sequence", three.create("lower", day, lower, nil), staleSequence, sent),
		conflict("no lines over three", empty.create("no lines", day, none, nil), staleSequence, sent),
		conflict("an equal sequence under another ID", three.create("equal", day, sent, nil), sequenceConflict, sent),

		create("a day without lines", "empty", 201, empty.create("empty", emptyDay, none, nil)),
		commit("its commit", "empty", 202, nil),
		settle("it is published", "empty", map[string]string{"state": `"published"`, "active_sequence": none, "control_totals": "{}"}),
		conflict("its sequence under another ID", empty.create("empty again", emptyDay, none, nil), sequenceConflict, none),

		create("a line without ServiceCategory", "faulty", 201, faulty.create("faulty", faultyDay, `[1,1,2]`, nil)),
		part("its part", "faulty", 1, 200, faulty.parts[0]),
		commit("its commit", "faulty", 202, nil),
		settle("it has failed", "faulty", map[string]string{"state": `"failed"`, "reason": `"checks"`, "failures_total": "1", "active_sequence": "null",
			"failures": `[{"part":1,"row_ordinal":2,"column":"ServiceCategory","check":"not_null"}]`}),

		create("a sum that differs", "sums", 201, one.create("sums", sumsDay, `[1,1,1]`,
			map[string]any{"control_totals": map[string]any{"USD": map[string]string{"billed": "8.000000000000", "effective": "7.000000000000"}}})),
		part("its part", "sums", 1, 200, one.parts[0]),
		commit("its commit", "sums", 202, nil),
		settle("it has failed", "sums", map[string]string{"state": `"failed"`, "reason": `"checks"`, "failures_total": "1",
			"failures":       `[{"part":null,"row_ordinal":0,"column":"BilledCost","check":"control_totals"}]`,
			"control_totals": `{"USD":{"billed":"7.000000000000","effective":"7.000000000000"}}`}),

		create("a validation", "validation", 201, one.create("validation", lateDay, `[1,1,1]`,
			map[string]any{"validate_only": true, "manifest": json.RawMessage(GoogleManifest)})),
		part("its part", "validation", 1, 200, one.parts[0]),
		commit("its commit", "validation", 202, nil),
		{Name: "it is validated", Method: "GET", Path: "/api/v1/cost/imports/{validation}", Status: 200, Settle: true, Fields: map[string]string{"state": `"validated"`}},

		{Name: "a new manifest version", Method: "PUT", Path: byDayPath + "/manifests/2", Body: manifestWith("mapping_version", 2), Status: 201},
		conflict("a new day under the old version", one.create("old version", lateDay, later, nil), staleSequence, "null"),
	}
}

// importFields are the ten fields of every import answer.
var importFields = strings.Fields("active_sequence control_totals failures failures_total import_id parts_held reason replay_eligible rows_per_part state")

var placeholder = regexp.MustCompile(`\{[a-z]+\}`)

// RunExchanges sends the table to base as tenant and compares each answer.
func RunExchanges(t *testing.T, base, tenant string) {
	t.Helper()
	kept := map[string]string{}
	for _, exchange := range Exchanges {
		path := placeholder.ReplaceAllStringFunc(exchange.Path, func(name string) string { return kept[strings.Trim(name, "{}")] })
		var header []string
		if strings.Contains(path, "/parts/") {
			sum := sha256.Sum256(exchange.Body)
			header = []string{"X-Pulsus-Part-SHA256", hex.EncodeToString(sum[:])}
		}
		status, answer := exchange.send(t, base, tenant, path, header)
		if status != exchange.Status {
			t.Errorf("%s: status %d, want %d: %s", exchange.Name, status, exchange.Status, answer)
			continue
		}
		fields := map[string]json.RawMessage{}
		if err := json.Unmarshal(answer, &fields); err != nil {
			t.Errorf("%s: %v: %s", exchange.Name, err, answer)
			continue
		}
		if _, isImport := fields["import_id"]; isImport {
			if names := slices.Sorted(maps.Keys(fields)); !slices.Equal(names, importFields) {
				t.Errorf("%s: fields %v, want %v", exchange.Name, names, importFields)
			}
		}
		for name, want := range exchange.Fields {
			if !sameJSON(t, fields[name], want) {
				t.Errorf("%s: %s is %s, want %s", exchange.Name, name, fields[name], want)
			}
		}
		if exchange.Keep != "" {
			var id string
			if err := json.Unmarshal(fields["import_id"], &id); err != nil {
				t.Errorf("%s: import_id %s", exchange.Name, fields["import_id"])
			}
			kept[exchange.Keep] = id
		}
	}
}

// settleFor is how long a question is asked again.
const settleFor = time.Minute

func (e Exchange) send(t *testing.T, base, tenant, path string, header []string) (status int, answer []byte) {
	t.Helper()
	validation := strings.Contains(e.Fields["state"], "validated")
	for until := time.Now().Add(settleFor); ; time.Sleep(200 * time.Millisecond) {
		status, answer, err := Do(t.Context(), base, tenant, e.Method, path, e.Body, header...)
		if err != nil {
			t.Fatalf("%s: %v", e.Name, err)
		}
		var im struct{ State string }
		if !e.Settle || json.Unmarshal(answer, &im) != nil || im.State != "committed" && (im.State != "validated" || validation) || time.Now().After(until) {
			return status, answer
		}
	}
}

// sameJSON compares two JSON texts by their values.
func sameJSON(t *testing.T, got json.RawMessage, want string) bool {
	t.Helper()
	if len(got) == 0 {
		return false
	}
	canonicalGot, gotErr := canonicalSHA(fmt.Appendf(nil, "[%s]", got))
	canonicalWant, wantErr := canonicalSHA(fmt.Appendf(nil, "[%s]", want))
	if gotErr != nil || wantErr != nil {
		t.Fatalf("%v %v: %s, %s", gotErr, wantErr, got, want)
	}
	return canonicalGot == canonicalWant
}
