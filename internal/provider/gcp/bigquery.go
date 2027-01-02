package gcp

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"time"

	"golang.org/x/oauth2"
	googleauth "golang.org/x/oauth2/google"

	"github.com/pulsusiq/costql-agent/internal/clock"
	"github.com/pulsusiq/costql-agent/internal/closing"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp/statements"
)

const (
	googleURL   = "https://bigquery.googleapis.com"
	googleScope = "https://www.googleapis.com/auth/bigquery.readonly"

	pageLines   = 2000
	askFor      = time.Minute      // how long Google holds a question for a statement's end
	answerLimit = 2 * time.Minute  // a request without an answer, body and all
	finishLimit = 30 * time.Minute // a statement that has not finished
)

// reach is how BigQuery is reached.
type reach struct {
	login   func(ctx context.Context) (*http.Client, error) // asked before each request
	baseURL string
	clock   clock.Clock
}

// googleLogin finds the credentials of the place that the agent runs in, of any
// type, at the first request, and has a token before each one.
func googleLogin() func(ctx context.Context) (*http.Client, error) {
	var mu sync.Mutex
	var tokens oauth2.TokenSource
	return func(ctx context.Context) (*http.Client, error) {
		mu.Lock()
		defer mu.Unlock()
		if tokens == nil {
			// The token source outlives the request that made it.
			lasting := context.WithValue(context.WithoutCancel(ctx), oauth2.HTTPClient, &http.Client{Timeout: answerLimit, CheckRedirect: direct})
			found, err := googleauth.FindDefaultCredentials(lasting, googleScope)
			if err != nil {
				return nil, err
			}
			tokens = found.TokenSource
		}
		if _, err := tokens.Token(); err != nil {
			return nil, err
		}
		return &http.Client{Transport: &oauth2.Transport{Source: tokens}}, nil
	}
}

// direct follows no redirect: what a request carries is for its own address.
func direct(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// bigquery sends the statements.
type bigquery struct {
	reach
	settings settings
	log      *slog.Logger
}

// The JSON of jobs.query and getQueryResults.

type parameterType struct {
	Type  string         `json:"type"`
	Array *parameterType `json:"arrayType,omitempty"`
}

type parameterValue struct {
	Value string           `json:"value,omitempty"`
	Array []parameterValue `json:"arrayValues,omitempty"`
}

type parameter struct {
	Name  string         `json:"name"`
	Type  parameterType  `json:"parameterType"`
	Value parameterValue `json:"parameterValue"`
}

func scalar(name, kind, value string) parameter {
	return parameter{name, parameterType{Type: kind}, parameterValue{Value: value}}
}

func textParameter(name, value string) parameter { return scalar(name, "STRING", value) }

func integerParameter(name string, value int64) parameter {
	return scalar(name, "INT64", strconv.FormatInt(value, 10))
}

func timeParameter(name string, value time.Time) parameter {
	return scalar(name, "TIMESTAMP", value.UTC().Format("2006-01-02 15:04:05-07:00"))
}

func textsParameter(name string, values []string) parameter {
	p := parameter{Name: name, Type: parameterType{Type: "ARRAY", Array: &parameterType{Type: "STRING"}}}
	for _, value := range values {
		p.Value.Array = append(p.Value.Array, parameterValue{Value: value})
	}
	return p
}

type queryRequest struct {
	Query              string      `json:"query"`
	UseLegacySQL       bool        `json:"useLegacySql"`
	ParameterMode      string      `json:"parameterMode"`
	QueryParameters    []parameter `json:"queryParameters"`
	Location           string      `json:"location"`
	MaximumBytesBilled string      `json:"maximumBytesBilled"`
	MaxResults         int         `json:"maxResults"`
	TimeoutMs          int64       `json:"timeoutMs"`
	JobTimeoutMs       string      `json:"jobTimeoutMs"`
	RequestID          string      `json:"requestId"`
	DryRun             bool        `json:"dryRun,omitempty"`
}

type field struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type queryAnswer struct {
	JobComplete  bool `json:"jobComplete"`
	JobReference struct {
		JobID string `json:"jobId"`
	} `json:"jobReference"`
	Schema struct {
		Fields []field `json:"fields"`
	} `json:"schema"`
	Rows []struct {
		Cells []struct {
			Value *string `json:"v"`
		} `json:"f"`
	} `json:"rows"`
	PageToken           string `json:"pageToken"`
	TotalBytesProcessed string `json:"totalBytesProcessed"`
}

func (b *bigquery) queriesURL() string {
	return b.baseURL + "/bigquery/v2/projects/" + url.PathEscape(b.settings.JobProject) + "/queries"
}

// begin sends a statement.
func (b *bigquery) begin(ctx context.Context, name string, parameters []parameter, dryRun bool) (queryAnswer, error) {
	var id [16]byte
	_, _ = rand.Read(id[:]) // it never fails
	body, err := json.Marshal(queryRequest{
		Query: statements.Text(name, b.settings.ExportTable), ParameterMode: "NAMED", QueryParameters: parameters,
		Location: b.settings.Location, MaximumBytesBilled: strconv.FormatInt(b.settings.MaxBytesBilled, 10), MaxResults: pageLines,
		TimeoutMs: askFor.Milliseconds(), JobTimeoutMs: strconv.FormatInt(finishLimit.Milliseconds(), 10),
		RequestID: hex.EncodeToString(id[:]), DryRun: dryRun,
	})
	if err != nil {
		return queryAnswer{}, err
	}
	return b.request(ctx, name, http.MethodPost, b.queriesURL(), body)
}

// plan has Google check a statement without running it, and says how many bytes
// it would read. No line of the export is read, so the error keeps Google's text.
func (b *bigquery) plan(ctx context.Context, name string, wanted []string, parameters []parameter) (int64, error) {
	answer, err := b.begin(ctx, name, parameters, true)
	if err != nil {
		return 0, err
	}
	if _, err := answer.order(name, wanted); err != nil {
		return 0, err
	}
	read, err := strconv.ParseInt(answer.TotalBytesProcessed, 10, 64)
	if err != nil {
		return 0, &provider.Error{Kind: provider.Refused, Text: name + ": no totalBytesProcessed"}
	}
	return read, nil
}

// answers are the rows of a statement that has finished, a page at a time.
type answers struct {
	b      *bigquery
	ctx    context.Context
	name   string
	job    string
	wanted []string
	page   [][]*string
	token  string
}

// run runs a statement and waits for its end; the rows come as they are asked
// for, with the wanted columns in their order.
func (b *bigquery) run(ctx context.Context, name string, wanted []string, parameters []parameter) (*answers, error) {
	answer, err := b.finished(ctx, name, parameters)
	if err != nil {
		return nil, withoutDetail(err)
	}
	b.log.Info("statement", "statement", name, "bytes", answer.TotalBytesProcessed)
	a := &answers{b: b, ctx: ctx, name: name, job: answer.JobReference.JobID, wanted: wanted}
	return a, a.keep(answer)
}

// finished sends a statement and asks until it is complete. The limit holds for
// that alone: between the pages PulsusDB publishes days.
func (b *bigquery) finished(ctx context.Context, name string, parameters []parameter) (queryAnswer, error) {
	limit := b.clock.Now().Add(finishLimit)
	timed, cancel := b.clock.WithDeadline(ctx, limit)
	defer cancel()
	answer, err := b.begin(timed, name, parameters, false)
	var waits clock.Waits
	for err == nil && !answer.JobComplete {
		if err = b.clock.Sleep(timed, waits.Next()); err == nil {
			answer, err = b.question(timed, name, answer.JobReference.JobID, "")
		}
	}
	if err != nil && ctx.Err() == nil && !b.clock.Now().Before(limit) {
		return queryAnswer{}, &provider.Error{Kind: provider.Retryable, Text: fmt.Sprintf("%s: not finished in %d minutes", name, int(finishLimit.Minutes()))}
	}
	if err != nil {
		return queryAnswer{}, ended(name, err)
	}
	return answer, nil
}

// question asks for a page of a statement's rows; without a token for the first.
func (b *bigquery) question(ctx context.Context, name, job, token string) (queryAnswer, error) {
	query := url.Values{"location": {b.settings.Location}, "maxResults": {strconv.Itoa(pageLines)}}
	if token != "" {
		query.Set("pageToken", token)
	}
	return b.request(ctx, name, http.MethodGet, b.queriesURL()+"/"+url.PathEscape(job)+"?"+query.Encode(), nil)
}

// order is where the wanted columns stand in a statement's rows, each found by
// its name and of the type that it has to have.
func (q *queryAnswer) order(statement string, wanted []string) ([]int, error) {
	order := make([]int, len(wanted))
	for i, name := range wanted {
		at := slices.IndexFunc(q.Schema.Fields, func(column field) bool { return column.Name == name })
		if at < 0 {
			return nil, &provider.Error{Kind: provider.Refused, Text: statement + ": no column " + name}
		}
		if got, want := q.Schema.Fields[at].Type, typeOf(name); got != want {
			return nil, &provider.Error{Kind: provider.Refused, Text: fmt.Sprintf("%s: column %s is %s, not %s", statement, name, got, want)}
		}
		order[i] = at
	}
	return order, nil
}

// keep takes an answer's rows.
func (a *answers) keep(answer queryAnswer) error {
	order, err := answer.order(a.name, a.wanted)
	if err != nil {
		return err
	}
	a.token, a.page = answer.PageToken, make([][]*string, 0, len(answer.Rows))
	for _, row := range answer.Rows {
		if len(row.Cells) != len(answer.Schema.Fields) {
			return &provider.Error{Kind: provider.Refused, Text: a.name + ": a row without all its columns"}
		}
		cells := make([]*string, len(order))
		for i, at := range order {
			cells[i] = row.Cells[at].Value
		}
		a.page = append(a.page, cells)
	}
	return nil
}

// next is the next row, or io.EOF.
func (a *answers) next() ([]*string, error) {
	for len(a.page) == 0 {
		if a.token == "" {
			return nil, io.EOF
		}
		answer, err := a.b.question(a.ctx, a.name, a.job, a.token)
		if err != nil {
			return nil, withoutDetail(ended(a.name, err))
		}
		if err := a.keep(answer); err != nil {
			return nil, err
		}
	}
	row := a.page[0]
	a.page = a.page[1:]
	return row, nil
}

// each gives every row to use.
func (a *answers) each(use func(record) error) error {
	at := placesOf(a.wanted)
	for {
		cells, err := a.next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := use(record{at, cells}); err != nil {
			return err
		}
	}
}

// ended makes a provider.Error of whatever ended a request.
func ended(name string, err error) error {
	var known *provider.Error
	if errors.As(err, &known) {
		return err
	}
	return &provider.Error{Kind: provider.Retryable, Text: name + ": interrupted"}
}

// withoutDetail drops Google's text, which can repeat a value of the bill.
func withoutDetail(err error) error {
	var known *provider.Error
	if errors.As(err, &known) {
		return &provider.Error{Kind: known.Kind, Text: known.Text}
	}
	return err
}

// request sends a request until Google has answered it, as often as clock.Retry has it.
func (b *bigquery) request(ctx context.Context, name, method, address string, body []byte) (answer queryAnswer, err error) {
	failure := name + ": no answer"
	err = clock.Retry(ctx, b.clock, func(int) (bool, error) {
		client, err := b.login(ctx)
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if err != nil {
			return false, &provider.Error{Kind: provider.Refused, Text: "login"} // err can name a credential's file
		}
		status, raw, err := send(ctx, client, method, address, body)
		switch {
		case err != nil:
			failure = name + ": no answer"
			return false, nil
		case status == http.StatusOK:
			answer = queryAnswer{}
			return json.Unmarshal(raw, &answer) == nil, nil
		}
		refusal := refusalOf(name, status, raw)
		failure = refusal.Text
		if refusal.Kind == provider.Retryable {
			return false, nil
		}
		return false, refusal
	})
	if errors.Is(err, clock.ErrExhausted) {
		return queryAnswer{}, &provider.Error{Kind: provider.Retryable, Text: failure}
	}
	if err != nil {
		return queryAnswer{}, ended(name, err)
	}
	return answer, nil
}

// send sends one request and reads its answer whole.
func send(ctx context.Context, client *http.Client, method, address string, body []byte) (status int, raw []byte, err error) {
	ctx, cancel := context.WithTimeout(ctx, answerLimit)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, address, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	here := *client
	here.CheckRedirect = direct
	response, err := here.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { err = closing.With(err, response.Body) }()
	raw, err = io.ReadAll(response.Body)
	return response.StatusCode, raw, err
}

// reasons are Google's words for a failure, such as accessDenied.
var reasons = regexp.MustCompile(`^[A-Za-z]{1,64}$`)

func refusalOf(name string, status int, raw []byte) *provider.Error {
	refusal := &provider.Error{Kind: provider.Refused, Text: fmt.Sprintf("%s: %d", name, status)}
	if status == http.StatusTooManyRequests || status >= 500 {
		refusal.Kind = provider.Retryable
	}
	var said struct {
		Error struct {
			Message string `json:"message"`
			Errors  []struct {
				Reason string `json:"reason"`
			} `json:"errors"`
		} `json:"error"`
	}
	if json.Unmarshal(raw, &said) != nil {
		return refusal
	}
	refusal.Detail = said.Error.Message
	if len(said.Error.Errors) > 0 && reasons.MatchString(said.Error.Errors[0].Reason) {
		refusal.Text += " " + said.Error.Errors[0].Reason
	}
	return refusal
}
