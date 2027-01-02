package gcp

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/pulsusiq/costql-agent/internal/dec"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/gcptest"
	"github.com/pulsusiq/costql-agent/internal/provider"
)

// cells are columns of a line or of a row by name; nil is null.
type cells map[string]*string

// golden is a case of cases-gcp.md: lines, and the row of each. What a line or a
// row does not have is as in the first one of the case Like.
type golden struct {
	Case  string  `json:"case"`
	Like  string  `json:"like"`
	Lines []cells `json:"lines"`
	Rows  []cells `json:"rows"`
}

func readGolden(t *testing.T, name string) golden {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "cases", filepath.Base(name)+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var g golden
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	line, row := g.Lines[0], g.Rows[0]
	if g.Like != "" {
		like := readGolden(t, g.Like)
		line, row = like.Lines[0], like.Rows[0]
	}
	line, row = maps.Clone(line), maps.Clone(row)
	for i := range g.Lines {
		g.Lines[i], g.Rows[i] = over(line, g.Lines[i]), over(row, g.Rows[i])
	}
	return g
}

func over(base, changes cells) cells {
	whole := maps.Clone(base)
	maps.Copy(whole, changes)
	return whole
}

func goldens(t *testing.T) map[string]golden {
	t.Helper()
	paths, err := filepath.Glob("testdata/cases/*.json")
	if err != nil || len(paths) < 19 {
		t.Fatalf("%d cases, %v", len(paths), err)
	}
	all := map[string]golden{}
	for _, path := range paths {
		name := strings.TrimSuffix(filepath.Base(path), ".json")
		all[name] = readGolden(t, name)
	}
	return all
}

// converted are the rows of lines, by column.
func converted(t *testing.T, lines []cells) []cells {
	t.Helper()
	f := newFixture(t, "2026-01-02")
	next := 0
	source := func() ([]*string, error) {
		if next == len(lines) {
			return nil, io.EOF
		}
		next++
		var row []*string
		for _, name := range lineColumns {
			row = append(row, lines[next-1][name])
		}
		return row, nil
	}
	var all []delivery
	var changes []provider.Change
	for _, line := range lines {
		scope := scopeOf(record{placesOf([]string{"billing_account_id", "invoice_month", "usage_day"}), []*string{line["billing_account_id"], line["invoice_month"], line["usage_day"]}})
		if len(changes) == 0 || changes[len(changes)-1].Scope.String() != scope.String() {
			changes = append(changes, provider.Change{Scope: scope, Day: *line["usage_day"], Bill: *line["invoice_month"]})
		}
	}
	r := &reading{log: slog.New(slog.DiscardHandler), unknown: unknowns{}}
	if err := r.cut(source, changes, drain(&all)); err != nil {
		t.Fatal(err)
	}
	var out []cells
	for _, d := range all {
		for _, row := range d.rows {
			named := cells{}
			for i, c := range f.google.Columns() {
				named[c.Name] = nil
				if !row[i].Null {
					named[c.Name] = &row[i].Text
				}
			}
			out = append(out, named)
		}
	}
	return out
}

func text(value *string) string {
	if value == nil {
		return "null"
	}
	return *value
}

// differences are the columns of two lists of rows that differ.
func differences(got, want []cells) []string {
	if len(got) != len(want) {
		return []string{"the number of rows"}
	}
	var out []string
	for i := range want {
		names := maps.Clone(want[i])
		maps.Copy(names, got[i])
		for _, name := range slices.Sorted(maps.Keys(names)) {
			held, has := got[i][name]
			if expected, known := want[i][name]; !has || !known || text(held) != text(expected) {
				out = append(out, name+" "+text(held)+", want "+text(expected))
			}
		}
	}
	return out
}

func TestGoldens(t *testing.T) {
	for name, g := range goldens(t) {
		t.Run(name, func(t *testing.T) {
			for _, difference := range differences(converted(t, g.Lines), g.Rows) {
				t.Errorf("%s: %s", g.Case, difference)
			}
		})
	}
}

// TestEveryColumn leaves the value of each column out in turn: a case has to see it.
func TestEveryColumn(t *testing.T) {
	if len(columns) != 74 {
		t.Fatalf("%d columns, want 54 of FOCUS and 20 of our own", len(columns))
	}
	always := strings.Fields("BillingAccountName CommitmentDiscountCategory CommitmentDiscountId CommitmentDiscountName CommitmentDiscountQuantity " +
		"CommitmentDiscountStatus CommitmentDiscountType CommitmentDiscountUnit SkuMeter SkuPriceDetails")
	all := goldens(t)
	for i := range columns {
		name, value := columns[i].name, columns[i].value
		columns[i].value = func(*charge) focus.Value { return focus.Value{Null: true} }
		seen := 0
		for _, g := range all {
			seen += len(differences(converted(t, g.Lines), g.Rows))
		}
		columns[i].value = value
		if isNull := slices.Contains(always, name); (seen == 0) != isNull {
			t.Errorf("%s left out: %d differences", name, seen)
		}
	}
}

// TestPricing: what the price of a correction is found from.
func TestPricing(t *testing.T) {
	all := goldens(t)
	set := func(line cells, changes map[string]string) cells {
		changed := maps.Clone(line)
		for name, value := range changes {
			changed[name] = &value
			if value == "" {
				changed[name] = nil
			}
		}
		return changed
	}
	negation, usual := all["G24"].Lines[1], all["G01"].Lines[0]
	for _, c := range []struct {
		name string
		line cells
		want map[string]string
	}{
		{"a negation without the contracted cost takes cost as it stands", set(negation, map[string]string{"cost_at_effective_price_default": ""}),
			map[string]string{"ListCost": "-10.000000000000", "ContractedCost": "-10.000000000000"}},
		{"a negation under another model, from the prices", set(negation, map[string]string{"cost_at_effective_price_default": "", "cost_at_list": "", "list_price": "2", "effective_price_default": "1.5",
			"consumption_model_id": "M-1", "consumption_model_description": "Compute Flexible CUDs 1 Year"}),
			map[string]string{"ListCost": "-20.000000000000", "ContractedCost": "-15.000000000000", "SkuPriceId": "SKU-A:0:M-1"}},
		{"Google's line called Invoice", set(usual, map[string]string{"service_description": "Invoice"}), map[string]string{"ChargeCategory": "Adjustment", "x_AgentRule": "R2"}},
		{"the Default model", set(usual, map[string]string{"consumption_model_id": "D-1", "consumption_model_description": "Default"}), map[string]string{"SkuPriceId": "SKU-A:0"}},
		{"no list price in any form", set(usual, map[string]string{"cost_at_list": "", "list_price": ""}), map[string]string{"ListCost": "null", "ContractedCost": "0.400000000000"}},
	} {
		rows := converted(t, []cells{c.line})
		if len(rows) != 1 {
			t.Errorf("%s: %d rows", c.name, len(rows))
			continue
		}
		for name, want := range c.want {
			if got := text(rows[0][name]); got != want {
				t.Errorf("%s: %s %s, want %s", c.name, name, got, want)
			}
		}
	}
}

// TestInvoiceAdjustments: what an adjustment is, its type says, also where Google books it on the invoice itself.
func TestInvoiceAdjustments(t *testing.T) {
	invoice, correction := "Invoice", "PRICE_CORRECTION"
	adjusted := readGolden(t, "G23").Lines
	lines := []cells{adjusted[0], adjusted[1], over(adjusted[0], cells{"adjustment_type": &correction})}
	for at, want := range []string{"Credit", "Adjustment", "Adjustment"} {
		row := converted(t, []cells{over(lines[at], cells{"service_description": &invoice})})[0]
		if got := text(row["ChargeCategory"]); got != want {
			t.Errorf("%s: %s, want %s", text(lines[at]["adjustment_type"]), got, want)
		}
	}
}

// TestServiceNames: Google's SKU pages and its export's page spell several services differently.
func TestServiceNames(t *testing.T) {
	usual := readGolden(t, "G01").Lines[0]
	for name, category := range map[string]string{
		"Cloud Spanner": "Databases", "Cloud Bigtable": "Databases", "Cloud Firestore": "Databases", "Cloud Memorystore for Redis": "Databases", "AlloyDB": "Databases",
		"Cloud Pub/Sub": "Integration", "Cloud Dataflow": "Analytics", "Cloud Filestore": "Storage",
		"Cloud Key Management Service (KMS)": "Security", "Source Repository": "Developer Tools", "Stackdriver": "Management and Governance",
	} {
		line := over(usual, cells{"service_description": &name})
		if got := text(converted(t, []cells{line})[0]["ServiceCategory"]); got != category {
			t.Errorf("%s: %s, want %s", name, got, category)
		}
		if _, known := serviceOf(name, ""); !known {
			t.Errorf("%s is logged as unknown", name)
		}
	}
}

// TestNotANumber: the day stops, with row and column and without the value.
func TestNotANumber(t *testing.T) {
	for _, c := range []struct{ column, value string }{{"cost", "MARKER"}, {"usage_amount", "1e30"}, {"credits", "MARKER"}, {"cost", ""}} {
		f := newFixture(t, "2026-11-02")
		line := gcptest.Charge("2026-11-15T10:00", "202611", "1", gcptest.At("2026-11-15T10:00").UnixMicro())
		f.export.Add(line, line.With(gcptest.Line{"resource_name": "z", c.column: c.value}))
		found := f.found()
		err := f.google.Read(t.Context(), found.Changes, found.Until, drain(&[]delivery{}))
		var cell *focus.CellError
		if !errors.As(err, &cell) || cell.Column != c.column || cell.Row == 0 || strings.Contains(err.Error(), "MARKER") {
			t.Errorf("%s %q: %v", c.column, c.value, err)
		}
	}
}

// add adds a column over rows, by a key column; a null counts under "".
func add(t *testing.T, rows []cells, name string, key func(cells) string) map[string]dec.D {
	t.Helper()
	sums := map[string]dec.D{}
	for _, row := range rows {
		if row[name] == nil {
			continue
		}
		value, err := dec.Parse(*row[name])
		if err != nil {
			t.Fatal(err)
		}
		if sums[key(row)], err = sums[key(row)].Add(value); err != nil {
			t.Fatal(err)
		}
	}
	return sums
}

func tag(t *testing.T, name string) func(cells) string {
	return func(row cells) string {
		tags := map[string]string{}
		if err := json.Unmarshal([]byte(text(row["Tags"])), &tags); err != nil {
			t.Fatal(err)
		}
		return tags[name]
	}
}

// rowsNamed reads an export whole, each row by its columns' names.
func rowsNamed(t *testing.T, startDay string, lines []gcptest.Line) []cells {
	t.Helper()
	f := newFixture(t, startDay)
	f.export.Add(lines...)
	var out []cells
	for _, d := range f.readAll() {
		for _, row := range d.rows {
			named := cells{}
			for i, c := range f.google.Columns() {
				if !row[i].Null {
					named[c.Name] = &row[i].Text
				}
			}
			out = append(out, named)
		}
	}
	return out
}

func wantSums(t *testing.T, what string, got map[string]dec.D, want map[string]string) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s: %v, want %v", what, got, want)
	}
	for key, sum := range want {
		if got[key].Short() != sum {
			t.Errorf("%s %q: %s, want %s", what, key, got[key].Short(), sum)
		}
	}
}

func TestNovember(t *testing.T) {
	rows := rowsNamed(t, "2026-11-02", gcptest.GM())
	for _, name := range []string{"BilledCost", "EffectiveCost"} {
		wantSums(t, name, add(t, rows, name, func(cells) string { return "all" }), map[string]string{"all": "192.99"})
		wantSums(t, name+" by team", add(t, rows, name, tag(t, "team")), map[string]string{"pay": "124", "data": "53", "": "15.99"})
	}
}

func TestClusters(t *testing.T) {
	rows := rowsNamed(t, "2026-11-02", gcptest.GK())
	byUnit := func(unit string) []cells {
		return slices.DeleteFunc(slices.Clone(rows), func(row cells) bool { return text(row["ConsumedUnit"]) != unit })
	}
	cluster := tag(t, "goog-k8s-cluster-name")
	// 5 and 2 core-hours; 16 and 8 GiB-hours.
	wantSums(t, "core seconds", add(t, byUnit("seconds"), "ConsumedQuantity", cluster), map[string]string{"shop": "18000", "batch": "7200"})
	wantSums(t, "memory", add(t, byUnit("byte-seconds"), "ConsumedQuantity", cluster), map[string]string{"shop": "61847529062400", "batch": "30923764531200"})
	wantSums(t, "effective", add(t, rows, "EffectiveCost", cluster), map[string]string{"shop": "0.54", "batch": "0.08", "": "0.04"})
}
