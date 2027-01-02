// Package gcptest is a stand-in for BigQuery's REST API: a table of export lines
// that answers the agent's three statements by their parameters, and nothing
// else. Only tests import it.
package gcptest

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	_ "time/tzdata" // US/Pacific, wherever the tests run

	"github.com/pulsusiq/costql-agent/internal/provider/gcp/statements"
)

// What the stand-in holds every request to.
const (
	Table      = "billing-project.billing.gcp_billing_export_resource_v1_0A0A0A_0A0A0A_0A0A0A"
	JobProject = "billing-project"
	Location   = "EU"
	MaxBytes   = 50_000_000_000
	Account    = "0A0A0A-0A0A0A-0A0A0A"

	pageLines = 2000
	// DryRunBytes is what each of the two statements would read: 41,943,040 for both.
	DryRunBytes = 20_971_520
)

// Inject answers requests of a statement with Status and Body instead.
type Inject struct {
	Statement string // "" for any
	Pages     bool   // for a later page or a question, not for the statement itself
	Times     int    // 0: always
	Status    int
	Body      string
	Header    map[string]string
}

// Knobs are what the stand-in does besides answering.
type Knobs struct {
	PageLines  int // lines a page; 0: 2,000
	Incomplete int // answers without jobComplete before the first page; -1: for ever
	Inject     []Inject
	DropColumn string            // a column that the answers lack
	Reverse    bool              // the columns in another order
	Types      map[string]string // columns that are of another type than they should be
	Before     func(Request)
}

// Request is one request that came.
type Request struct {
	Statement string // first.sql, changed.sql or read.sql
	DryRun    bool
	Page      bool // a later page, or a question for the first
	RequestID string
	Scopes    []string // of read.sql
	Since     int64    // of changed.sql
}

// Server is the stand-in, an http.Handler.
type Server struct {
	t *testing.T

	mu       sync.Mutex
	table    string
	lines    []Line
	knobs    Knobs
	used     map[int]int
	requests []Request
	jobs     map[string]*job
}

type job struct {
	request    Request
	given      arguments
	columns    []string
	rows       [][]any
	incomplete int
}

// New is a stand-in with an empty export.
func New(t *testing.T) *Server {
	return &Server{t: t, table: Table, used: map[int]int{}, jobs: map[string]*job{}}
}

// Add exports lines.
func (s *Server) Add(lines ...Line) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lines = append(s.lines, lines...)
}

// SetKnobs replaces the knobs.
func (s *Server) SetKnobs(knobs Knobs) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.knobs, s.used = knobs, map[int]int{}
}

// SetTable renames the export.
func (s *Server) SetTable(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.table = name
}

// Requests is what came so far.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.requests)
}

// Statements counts the requests that began a statement, by its name.
func (s *Server) Statements() map[string]int {
	count := map[string]int{}
	for _, request := range s.Requests() {
		if !request.Page {
			count[request.Statement]++
		}
	}
	return count
}

type parameter struct {
	Name string `json:"name"`
	Type struct {
		Type  string `json:"type"`
		Array *struct {
			Type string `json:"type"`
		} `json:"arrayType"`
	} `json:"parameterType"`
	Value struct {
		Value string `json:"value"`
		Array []struct {
			Value string `json:"value"`
		} `json:"arrayValues"`
	} `json:"parameterValue"`
}

type query struct {
	Query              string      `json:"query"`
	UseLegacySQL       *bool       `json:"useLegacySql"`
	ParameterMode      string      `json:"parameterMode"`
	QueryParameters    []parameter `json:"queryParameters"`
	Location           string      `json:"location"`
	MaximumBytesBilled string      `json:"maximumBytesBilled"`
	MaxResults         int         `json:"maxResults"`
	TimeoutMs          int         `json:"timeoutMs"`
	JobTimeoutMs       string      `json:"jobTimeoutMs"`
	RequestID          string      `json:"requestId"`
	DryRun             bool        `json:"dryRun"`
}

var requestIDs = regexp.MustCompile(`^[0-9a-f]{32}$`)

// ServeHTTP answers one request.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	path := "/bigquery/v2/projects/" + JobProject + "/queries"
	var held *job
	var token int
	switch {
	case r.Method == http.MethodPost && r.URL.Path == path:
		held = s.begin(r)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, path+"/"):
		held = s.jobs[strings.TrimPrefix(r.URL.Path, path+"/")]
		if r.URL.Query().Get("location") != Location || r.URL.Query().Get("maxResults") != strconv.Itoa(pageLines) {
			s.t.Errorf("page request %s", r.URL)
		}
		if text := r.URL.Query().Get("pageToken"); text != "" {
			token, _ = strconv.Atoi(text)
		}
		if held != nil {
			held.request.Page = true
		}
	}
	if held == nil {
		s.t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		refuse(w, http.StatusNotFound, "notFound")
		return
	}
	s.requests = append(s.requests, held.request)
	if before := s.knobs.Before; before != nil {
		s.mu.Unlock()
		before(held.request)
		s.mu.Lock()
	}
	for i, inject := range s.knobs.Inject {
		if (inject.Statement == "" || inject.Statement == held.request.Statement) && inject.Pages == held.request.Page &&
			(inject.Times == 0 || s.used[i] < inject.Times) {
			s.used[i]++
			for name, value := range inject.Header {
				w.Header().Set(name, value)
			}
			w.WriteHeader(inject.Status)
			s.write(w, []byte(inject.Body))
			return
		}
	}
	if held.rows == nil && !held.request.DryRun {
		s.run(held)
	}
	s.page(w, held, token)
}

func (s *Server) write(w http.ResponseWriter, body []byte) {
	if _, err := w.Write(body); err != nil {
		return // the client has gone; nothing is left to answer
	}
}

// Refusal is the body of a refused request.
func Refusal(status int, reason, message string) string {
	raw, _ := json.Marshal(map[string]any{"error": map[string]any{"code": status, "message": message,
		"errors": []map[string]string{{"reason": reason, "message": message}}}})
	return string(raw)
}

func refuse(w http.ResponseWriter, status int, reason string) {
	w.WriteHeader(status)
	_, _ = w.Write([]byte(Refusal(status, reason, reason)))
}

// begin reads a statement's request and holds it to what the agent must send.
func (s *Server) begin(r *http.Request) *job {
	var q query
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&q); err != nil {
		s.t.Errorf("the body of a query: %v", err)
		return nil
	}
	if q.UseLegacySQL == nil || *q.UseLegacySQL || q.ParameterMode != "NAMED" || q.Location != Location ||
		q.MaximumBytesBilled != strconv.Itoa(MaxBytes) || q.MaxResults != pageLines || q.TimeoutMs != 60000 ||
		q.JobTimeoutMs != "1800000" || !requestIDs.MatchString(q.RequestID) {
		s.t.Errorf("a query's settings: %+v", q)
		return nil
	}
	held := &job{request: Request{DryRun: q.DryRun, RequestID: q.RequestID}, incomplete: s.knobs.Incomplete}
	for _, name := range []string{statements.First, statements.Changed, statements.Read} {
		if text := statements.Text(name, s.table); text != "" && q.Query == text {
			held.request.Statement = name
		}
	}
	if held.request.Statement == "" {
		s.t.Errorf("a statement that is none of the three:\n%s", q.Query)
		return nil
	}
	given := arguments{t: s.t, statement: held.request.Statement, all: q.QueryParameters}
	switch held.request.Statement {
	case statements.First:
		held.columns = []string{"first_day", "new_lines", "latest_export_us", "other_accounts"}
		given.names("billing_account")
	case statements.Changed:
		held.columns = []string{"billing_account_id", "invoice_month", "usage_day", "latest_export_us", "new_lines"}
		given.names("since", "oldest_bill")
		held.request.Since = given.integer("since")
	case statements.Read:
		held.columns = append(slices.Clone(ReadColumns), "row_key")
		given.names("low", "high", "until", "scopes")
		held.request.Scopes = given.texts("scopes")
	}
	held.given = given
	s.jobs[fmt.Sprintf("job-%d", len(s.jobs)+1)] = held
	return held
}

func (s *Server) run(held *job) {
	given := held.given
	held.rows = [][]any{}
	switch held.request.Statement {
	case statements.First:
		held.rows = append(held.rows, s.first(given.text("billing_account", "STRING")))
	case statements.Changed:
		held.rows = s.changed(given.integer("since"), given.text("oldest_bill", "STRING"))
	case statements.Read:
		held.rows = s.read(given.timestamp("low"), given.timestamp("high"), given.integer("until"), held.request.Scopes)
	}
}

func (s *Server) page(w http.ResponseWriter, held *job, from int) {
	answer := map[string]any{"jobReference": map[string]string{"projectId": JobProject, "jobId": s.idOf(held), "location": Location},
		"totalBytesProcessed": strconv.Itoa(DryRunBytes), "jobComplete": true}
	if held.incomplete != 0 && !held.request.DryRun {
		held.incomplete--
		answer["jobComplete"] = false
		s.encode(w, answer)
		return
	}
	order := make([]int, 0, len(held.columns))
	for i, name := range held.columns {
		if name != s.knobs.DropColumn {
			order = append(order, i)
		}
	}
	if s.knobs.Reverse {
		slices.Reverse(order)
	}
	schema := []map[string]string{}
	for _, i := range order {
		schema = append(schema, map[string]string{"name": held.columns[i], "type": cmp.Or(s.knobs.Types[held.columns[i]], typeOf(held.columns[i])), "mode": "NULLABLE"})
	}
	answer["schema"] = map[string]any{"fields": schema}
	size := cmp.Or(s.knobs.PageLines, pageLines)
	to := min(from+size, len(held.rows))
	rows := []map[string]any{}
	for _, row := range held.rows[from:to] {
		cells := make([]map[string]any, len(order))
		for at, i := range order {
			cells[at] = map[string]any{"v": row[i]}
		}
		rows = append(rows, map[string]any{"f": cells})
	}
	if len(rows) > 0 {
		answer["rows"] = rows
	}
	if to < len(held.rows) {
		answer["pageToken"] = strconv.Itoa(to)
	}
	s.encode(w, answer)
}

// typeOf is the type that the statements give a column.
func typeOf(column string) string {
	if strings.HasSuffix(column, "_us") || column == "new_lines" || column == "other_accounts" {
		return "INTEGER"
	}
	return "STRING"
}

func (s *Server) encode(w http.ResponseWriter, answer map[string]any) {
	raw, err := json.Marshal(answer)
	if err != nil {
		s.t.Error(err)
	}
	s.write(w, raw)
}

func (s *Server) idOf(held *job) string {
	for id, other := range s.jobs {
		if other == held {
			return id
		}
	}
	return ""
}

// arguments are a statement's parameters.
type arguments struct {
	t         *testing.T
	statement string
	all       []parameter
}

func (a arguments) names(want ...string) {
	var got []string
	for _, p := range a.all {
		got = append(got, p.Name)
	}
	if !slices.Equal(slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(want))) {
		a.t.Errorf("%s: parameters %v, want %v", a.statement, got, want)
	}
}

func (a arguments) named(name, kind string) parameter {
	for _, p := range a.all {
		if p.Name == name {
			if p.Type.Type != kind {
				a.t.Errorf("%s: @%s is a %s, want %s", a.statement, name, p.Type.Type, kind)
			}
			return p
		}
	}
	return parameter{}
}

func (a arguments) text(name, kind string) string { return a.named(name, kind).Value.Value }

func (a arguments) integer(name string) int64 {
	number, err := strconv.ParseInt(a.text(name, "INT64"), 10, 64)
	if err != nil {
		a.t.Errorf("%s: @%s: %v", a.statement, name, err)
	}
	return number
}

func (a arguments) timestamp(name string) int64 {
	at, err := time.Parse("2006-01-02 15:04:05-07:00", a.text(name, "TIMESTAMP"))
	if err != nil {
		a.t.Errorf("%s: @%s: %v", a.statement, name, err)
	}
	return at.UnixMicro()
}

func (a arguments) texts(name string) []string {
	p := a.named(name, "ARRAY")
	if p.Type.Array == nil || p.Type.Array.Type != "STRING" {
		a.t.Errorf("%s: @%s is no array of texts", a.statement, name)
	}
	var out []string
	for _, v := range p.Value.Array {
		out = append(out, v.Value)
	}
	return out
}

const dayMicros = 24 * 60 * 60 * 1_000_000

// partition is the first instant of the day that a line was loaded on.
func partition(line Line) int64 {
	column := "export_us"
	if _, set := line[loadedColumn]; set {
		column = loadedColumn
	}
	return line.integer(column) / dayMicros * dayMicros
}

var pacific = func() *time.Location {
	zone, err := time.LoadLocation("US/Pacific")
	if err != nil {
		panic(err)
	}
	return zone
}()

func (s *Server) first(account string) []any {
	var firstDay, latest any
	earliest, newest, others := int64(0), int64(0), 0
	for _, line := range s.lines {
		start := line.integer("usage_start_us")
		if line["invoice_month"] == time.UnixMicro(start).In(pacific).Format("200601") && (firstDay == nil || start < earliest) {
			earliest, firstDay = start, day(start)
		}
		if exported := line.integer("export_us"); exported > newest {
			newest, latest = exported, strconv.FormatInt(exported, 10)
		}
		if line["billing_account_id"] != account {
			others++
		}
	}
	return []any{firstDay, strconv.Itoa(len(s.lines)), latest, strconv.Itoa(others)}
}

func (s *Server) changed(since int64, oldestBill string) [][]any {
	type group struct{ account, month, day string }
	latest, count := map[group]int64{}, map[group]int{}
	var order []group
	for _, line := range s.lines {
		exported := line.integer("export_us")
		if partition(line) < since/dayMicros*dayMicros-dayMicros || exported <= since || line["invoice_month"] < oldestBill {
			continue
		}
		key := group{line["billing_account_id"], line["invoice_month"], day(line.integer("usage_start_us"))}
		if count[key] == 0 {
			order = append(order, key)
		}
		latest[key] = max(latest[key], exported)
		count[key]++
	}
	slices.Reverse(order) // BigQuery promises no order
	rows := [][]any{}
	for _, key := range order {
		rows = append(rows, []any{key.account, key.month, key.day, strconv.FormatInt(latest[key], 10), strconv.Itoa(count[key])})
	}
	return rows
}

func (s *Server) read(low, high, until int64, scopes []string) [][]any {
	type found struct {
		line       Line
		start      int64
		day, rowID string
	}
	var lines []found
	for _, line := range s.lines {
		start := line.integer("usage_start_us")
		at := day(start)
		if loaded := partition(line); loaded < low || loaded >= high || line.integer("export_us") > until ||
			!slices.Contains(scopes, line["billing_account_id"]+"|"+line["invoice_month"]+"|"+at) {
			continue
		}
		raw, err := json.Marshal(line)
		if err != nil {
			s.t.Error(err)
		}
		sum := sha256.Sum256(raw)
		lines = append(lines, found{line, start, at, hex.EncodeToString(sum[:])})
	}
	slices.SortStableFunc(lines, func(one, other found) int {
		return cmp.Or(cmp.Compare(one.line["billing_account_id"], other.line["billing_account_id"]), cmp.Compare(one.day, other.day),
			cmp.Compare(one.line["invoice_month"], other.line["invoice_month"]), cmp.Compare(one.start, other.start), cmp.Compare(one.rowID, other.rowID))
	})
	rows := [][]any{}
	for _, held := range lines {
		row := make([]any, 0, len(ReadColumns)+1)
		for _, name := range ReadColumns {
			value, set := held.line[name]
			switch {
			case name == "usage_day":
				row = append(row, held.day)
			case set:
				row = append(row, value)
			default:
				row = append(row, nil)
			}
		}
		rows = append(rows, append(row, held.rowID))
	}
	return rows
}

func day(micros int64) string { return time.UnixMicro(micros).UTC().Format(time.DateOnly) }

// Settings is the settings block of a source that reads the stand-in from startDay on.
func Settings(startDay string) string {
	return fmt.Sprintf("{export_table: %s, job_project: %s, location: %s, billing_account: %s, start_day: %s, max_bytes_billed: %d}",
		Table, JobProject, Location, Account, startDay, MaxBytes)
}
