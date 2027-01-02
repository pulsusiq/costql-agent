package gcp

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pulsusiq/costql-agent/internal/gcptest"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp/statements"
	"github.com/pulsusiq/costql-agent/internal/testfs"
)

// hours are n charges of 2 December and later, an hour each, n of them on a day.
func hours(days, perDay int) []gcptest.Line {
	var lines []gcptest.Line
	for day := range days {
		for number := range perDay {
			start := gcptest.At("2026-12-02T10:00").AddDate(0, 0, day)
			line := gcptest.Charge(start.Format("2006-01-02T15:04"), start.Format("200601"), fmt.Sprintf("%d", number+1), start.Add(6*time.Hour).UnixMicro())
			lines = append(lines, line.With(gcptest.Line{"resource_name": fmt.Sprintf("vm-%d-%d", day, number)}))
		}
	}
	return lines
}

func rowsOf(deliveries []delivery) int {
	count := 0
	for _, d := range deliveries {
		count += len(d.rows)
	}
	return count
}

func TestPages(t *testing.T) {
	f := newFixture(t, "2026-12-02")
	f.export.Add(hours(2, 3)...)
	whole := f.readAll()
	if rowsOf(whole) != 6 || len(whole) != 2 {
		t.Fatalf("%d rows in %d deliveries", rowsOf(whole), len(whole))
	}
	for name, knobs := range map[string]gcptest.Knobs{
		"three pages":              {PageLines: 2},
		"not complete twice":       {PageLines: 2, Incomplete: 2},
		"columns in another order": {Reverse: true},
		"503, then 200":            {Inject: []gcptest.Inject{{Statement: statements.Read, Times: 1, Status: 503}, {Statement: statements.Read, Pages: true, Times: 1, Status: 429}}, PageLines: 2},
	} {
		f.export.SetKnobs(knobs)
		before := len(f.export.Requests())
		if got := f.readAll(); !reflect.DeepEqual(got, whole) {
			t.Errorf("%s: other rows", name)
		}
		// One ID for every try of a statement, and another for the next.
		ids := map[string]string{}
		for _, request := range f.export.Requests()[before:] {
			if held, seen := ids[request.Statement]; seen && held != request.RequestID {
				t.Errorf("%s: %s has two IDs", name, request.Statement)
			}
			ids[request.Statement] = request.RequestID
		}
		if ids[statements.Changed] == ids[statements.Read] {
			t.Errorf("%s: both statements have one ID", name)
		}
	}
	if got := fmt.Sprint(f.clock.Sleeps()); !strings.Contains(got, "1s 2s") {
		t.Errorf("sleeps %s", got)
	}
}

func TestGoogleRefuses(t *testing.T) {
	for _, c := range []struct {
		name  string
		knobs gcptest.Knobs
		tries int
		want  provider.Error
	}{
		{"no permission", gcptest.Knobs{Inject: []gcptest.Inject{{Status: 403, Body: gcptest.Refusal(403, "accessDenied", "MARKER")}}}, 1,
			provider.Error{Kind: provider.Refused, Text: "changed.sql: 403 accessDenied"}},
		{"over the byte limit", gcptest.Knobs{Inject: []gcptest.Inject{{Status: 400, Body: gcptest.Refusal(400, "bytesBilledLimitExceeded", "MARKER")}}}, 1,
			provider.Error{Kind: provider.Refused, Text: "changed.sql: 400 bytesBilledLimitExceeded"}},
		{"429 for ever", gcptest.Knobs{Inject: []gcptest.Inject{{Status: 429, Body: gcptest.Refusal(429, "rateLimitExceeded", "MARKER")}}}, 5,
			provider.Error{Kind: provider.Retryable, Text: "changed.sql: 429 rateLimitExceeded"}},
		{"a column is missing", gcptest.Knobs{DropColumn: "usage_day"}, 1,
			provider.Error{Kind: provider.Refused, Text: "changed.sql: no column usage_day"}},
		{"a column of another type", gcptest.Knobs{Types: map[string]string{"invoice_month": "INTEGER"}}, 1,
			provider.Error{Kind: provider.Refused, Text: "changed.sql: column invoice_month is INTEGER, not STRING"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, "2026-12-02")
			f.export.Add(hours(1, 1)...)
			f.export.SetKnobs(c.knobs)
			_, err := f.google.Changed(t.Context(), f.clock.Now(), nil)
			if got := errorOf(t, err); got != c.want {
				t.Errorf("%+v, want %+v", got, c.want)
			}
			if got := len(f.export.Requests()); got != c.tries {
				t.Errorf("%d requests, want %d", got, c.tries)
			}
			if strings.Contains(f.logs.String(), "MARKER") {
				t.Errorf("Google's text is logged: %s", f.logs)
			}
		})
	}
}

func TestNoLogin(t *testing.T) {
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", t.TempDir()+"/none.json")
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests++ }))
	defer server.Close()
	f := newFixture(t, "2026-12-02")
	google, err := newGoogle(reach{login: googleLogin(), baseURL: server.URL, clock: f.clock}, node(t, gcptest.Settings("2026-12-02")), f.google.(*google).bigquery.log)
	if err != nil {
		t.Fatal(err)
	}
	_, err = google.Changed(t.Context(), f.clock.Now(), nil)
	if got := errorOf(t, err); got != (provider.Error{Kind: provider.Refused, Text: "login"}) || requests != 0 {
		t.Errorf("%+v, %d requests", got, requests)
	}
	if strings.Contains(f.logs.String(), "none.json") {
		t.Errorf("the credential's path is logged: %s", f.logs)
	}
}

// TestLoginRedirect: what a login is asked with goes to no other address.
func TestLoginRedirect(t *testing.T) {
	requests := 0
	second := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests++ }))
	defer second.Close()
	first := httptest.NewServer(http.RedirectHandler(second.URL, http.StatusTemporaryRedirect))
	defer first.Close()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	credentials, err := json.Marshal(map[string]string{"type": "service_account", "client_email": "agent@billing-project.example", "token_uri": first.URL,
		"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}))})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", testfs.Write(t, t.TempDir(), "login.json", credentials))
	if _, err := googleLogin()(t.Context()); err == nil || requests != 0 {
		t.Errorf("%v, %d requests to the second server", err, requests)
	}
}

func TestRedirect(t *testing.T) {
	requests := 0
	second := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests++ }))
	defer second.Close()
	f := newFixture(t, "2026-12-02")
	f.export.SetKnobs(gcptest.Knobs{Inject: []gcptest.Inject{{Status: 302, Header: map[string]string{"Location": second.URL}}}})
	_, err := f.google.Changed(t.Context(), f.clock.Now(), nil)
	if got := errorOf(t, err); got != (provider.Error{Kind: provider.Refused, Text: "changed.sql: 302"}) || requests != 0 {
		t.Errorf("%+v, %d requests to the second server", got, requests)
	}
}

// TestNoEnd: a statement has 30 minutes to finish; its pages have no limit.
func TestNoEnd(t *testing.T) {
	f := newFixture(t, "2026-12-02")
	f.export.Add(hours(2, 3)...)
	began := f.clock.Now()
	f.export.SetKnobs(gcptest.Knobs{Incomplete: -1, Before: func(gcptest.Request) { f.clock.Advance(time.Minute) }})
	_, err := f.google.Changed(t.Context(), began, nil)
	if got := errorOf(t, err); got != (provider.Error{Kind: provider.Retryable, Text: "changed.sql: not finished in 30 minutes"}) {
		t.Errorf("%+v", got)
	}
	if took := f.clock.Now().Sub(began); took < 30*time.Minute || took > 32*time.Minute {
		t.Errorf("ended after %v", took)
	}
	f.export.SetKnobs(gcptest.Knobs{PageLines: 2, Before: func(request gcptest.Request) {
		if request.Page {
			f.clock.Advance(40 * time.Minute)
		}
	}})
	if got := rowsOf(f.readAll()); got != 6 {
		t.Errorf("%d rows", got)
	}
}

func TestInterrupted(t *testing.T) {
	f := newFixture(t, "2026-12-02")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := f.google.Changed(ctx, f.clock.Now(), nil); errorOf(t, err).Kind != provider.Retryable {
		t.Errorf("%v", err)
	}
}

func TestCheck(t *testing.T) {
	f := newFixture(t, "2026-12-30")
	f.export.Add(gcptest.GB()...)
	report, err := f.google.Check(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if want := (provider.Report{FirstDay: "2026-12-29", Lines: 8, StartDay: "2026-12-30", NewestExport: gcptest.FirstBillNewest, ReadBytes: 41_943_040}); !reflect.DeepEqual(report, want) {
		t.Errorf("%+v, want %+v", report, want)
	}
	var order []string
	for _, request := range f.export.Requests() {
		order = append(order, fmt.Sprint(request.Statement, " ", request.DryRun))
	}
	if want := []string{"changed.sql true", "read.sql true", "first.sql false"}; !slices.Equal(order, want) {
		t.Errorf("requests %v, want %v", order, want)
	}
	f.export.SetKnobs(gcptest.Knobs{Types: map[string]string{"service_description": "INTEGER"}})
	if _, err = f.google.Check(t.Context()); err == nil || err.Error() != "read.sql: column service_description is INTEGER, not STRING" {
		t.Errorf("a service by number: %v", err)
	}
	f.export.SetKnobs(gcptest.Knobs{Inject: []gcptest.Inject{{Statement: statements.Changed, Status: 400, Body: gcptest.Refusal(400, "invalidQuery", "Unrecognized name: export_time")}}})
	_, err = f.google.Check(t.Context())
	if got := errorOf(t, err); got != (provider.Error{Kind: provider.Refused, Text: "changed.sql: 400 invalidQuery", Detail: "Unrecognized name: export_time"}) {
		t.Errorf("%+v", got)
	}
	if got := f.export.Statements()[statements.First]; got != 1 {
		t.Errorf("first.sql sent %d times", got)
	}
}
