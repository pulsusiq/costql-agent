package push

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/pulsusiq/costql-agent/internal/clock"
	"github.com/pulsusiq/costql-agent/internal/manifest"
	"github.com/pulsusiq/costql-agent/internal/obs"
)

// Register is step 1: once a run, or before the push command's delivery, but not with --validate-only.
func (c *Client) Register(ctx context.Context, source string, m manifest.Manifest) (o Outcome, ok bool) {
	a, err := c.do(ctx, request{method: http.MethodPut,
		path: "/api/v1/cost/sources/" + segment(source) + "/manifests/" + strconv.FormatUint(m.MappingVersion, 10),
		body: bytesBody(m.Bytes), header: jsonBody, acted: []int{200, 201}})
	if err != nil {
		return c.ended(ctx, err), false
	}
	c.log.Info("manifest", "source", source, "mapping_version", m.MappingVersion, "status", a.status)
	return Outcome{}, true
}

var jsonBody = [][2]string{{"Content-Type", "application/json"}}

// errPollTimeout is an import that has no end after poll_timeout.
var errPollTimeout = errors.New("the import has not ended within poll_timeout")

// ended is how a delivery ends when a request of it has.
func (c *Client) ended(ctx context.Context, err error) Outcome {
	var refusal *refusalError
	var source *Ended
	switch {
	case ctx.Err() != nil:
		return Outcome{Kind: Retryable, Reason: "interrupted"}
	case errors.As(err, &refusal):
		return Outcome{Kind: Refused, Reason: refusal.reason(), Names: refusal.names}
	case errors.As(err, &source):
		return Outcome{Kind: source.Kind, Reason: source.Reason}
	case errors.Is(err, clock.ErrExhausted):
		return Outcome{Kind: Retryable, Reason: "no_answer"}
	case errors.Is(err, errPollTimeout), !isLocal(err): // a request that the deadline ended
		return Outcome{Kind: Retryable, Reason: "poll_timeout"}
	}
	c.log.Error(obs.Input, "error", err.Error())
	return Outcome{Kind: Error, Reason: "local"}
}

// Send is steps 2 to 4: every answer that holds an import is judged by the one
// rule, which says what comes next.
func (c *Client) Send(ctx context.Context, d *Delivery) Outcome {
	p := &pushRun{c: c, d: d, held: filepath.Join(d.Parts.Dir, "held")}
	o := p.run(ctx)
	if o.ImportID == "" {
		o.ImportID = p.importID
	}
	return o
}

// pushRun is one push's progress.
type pushRun struct {
	c          *Client
	d          *Delivery
	held       string // the file of the parts that the import holds
	importID   string
	state      string
	sentCommit bool
	creates    int
	receives   int    // how often the import was found receiving since it was created
	partsHeld  uint64 // and how many parts it held the last time
	waits      clock.Waits
	deadline   time.Time
}

// next is what follows an import's answer.
type next int

const (
	toReceive next = iota // send the parts it lacks, then commit
	toEnd                 // the outcome is decided
	toReplay              // load it again
	toCreate              // begin it again
	toWait                // ask again
)

func (p *pushRun) run(outer context.Context) Outcome {
	if err := p.fits(); err != nil {
		return p.c.ended(outer, err)
	}
	ctx := outer
	im, err := p.create(ctx)
	for err == nil {
		n, o := p.judge(im)
		if (n == toWait || n == toReplay) && p.deadline.IsZero() {
			p.deadline = p.c.cfg.Clock.Now().Add(p.c.cfg.PollTimeout)
			timed, cancel := p.c.cfg.Clock.WithDeadline(outer, p.deadline)
			defer cancel()
			ctx = timed
		}
		switch n {
		case toEnd:
			return o
		case toCreate:
			im, err = p.create(ctx)
		case toReceive:
			if p.stuck(im) {
				return p.outcome(Failed, importView{State: im.State, Reason: "no_progress"})
			}
			im, err = p.receive(ctx, im)
		case toReplay:
			im, err = p.replay(ctx)
		case toWait:
			im, err = p.wait(ctx)
		}
	}
	return p.c.ended(outer, err)
}

func (p *pushRun) outcome(kind Kind, im importView) Outcome {
	return Outcome{Kind: kind, ImportID: p.importID, State: im.State, Reason: im.Reason, ActiveSequence: im.ActiveSequence,
		Failures: im.Failures, FailuresTotal: im.FailuresTotal, ControlTotals: im.ControlTotals}
}

// judge is the one decision on an import, whichever request it answers (design §5.4).
func (p *pushRun) judge(im importView) (next, Outcome) {
	switch {
	case im.State == "receiving":
		return toReceive, Outcome{}
	case im.State == "published", im.State == "superseded":
		kind := Unchanged
		if p.sentCommit {
			kind = Published
		}
		return toEnd, p.outcome(kind, im)
	case im.State == "validated" && p.d.ValidateOnly:
		return toEnd, p.outcome(Validated, im)
	case im.State == "failed" && im.Reason == "load":
		return toReplay, Outcome{}
	case im.State == "failed" && im.Reason == "expired" && p.creates < 2:
		return toCreate, Outcome{}
	case im.State == "failed":
		return toEnd, p.outcome(Failed, im)
	case im.State == "quarantined":
		kind := p.overtaken(im)
		if kind == Unchanged {
			im.Reason = "" // nothing is wrong
		}
		return toEnd, p.outcome(kind, im)
	}
	return toWait, Outcome{}
}

// overtaken is what it means that PulsusDB has something else for the scope.
func (p *pushRun) overtaken(im importView) Kind {
	switch {
	case slices.Compare(im.ActiveSequence, p.d.Sequence) > 0:
		if p.d.Manifest.VersionFirst && im.ActiveSequence[0] > p.d.Manifest.MappingVersion {
			return Refused // a newer agent has this source
		}
		return Older
	case im.Reason == "sequence_conflict" && p.d.RowCount == 0 && slices.Equal(im.ActiveSequence, p.d.Sequence):
		return Unchanged // a day without lines is there
	case im.Reason == "sequence_conflict":
		return Failed
	}
	return Refused // there is a newer manifest
}

// stuck says whether asking has twice found the import as it was, in spite of what was sent between.
func (p *pushRun) stuck(im importView) bool {
	p.receives++
	before := p.partsHeld
	p.partsHeld = im.PartsHeld
	return p.receives > 2 && im.PartsHeld <= before // the first was the create's answer
}

// answered keeps what an answer says of the import.
func (p *pushRun) answered(im importView) importView {
	if im.ID != "" {
		p.importID = im.ID
	}
	p.state = im.State
	return im
}

func (p *pushRun) failure(importID string, f Failure) {
	if importID == "" {
		importID = p.importID
	}
	p.c.log.Error("import check", "source", p.d.Source, "scope", p.d.Scope, "import_id", importID,
		"part", f.Part, "row_ordinal", f.RowOrdinal, "column", f.Column, "check", f.Check)
}

// do sends a request whose answer, with a status of imports, is the import.
func (p *pushRun) do(ctx context.Context, r request) (answer, error) {
	r.held, r.heldFS, r.onFailure = p.held, p.d.Parts.FS, p.failure
	return p.c.do(ctx, r)
}

func (p *pushRun) path(of string) string {
	return "/api/v1/cost/imports/" + segment(p.importID) + of
}

func (p *pushRun) create(ctx context.Context) (importView, error) {
	d := p.d
	body, err := json.Marshal(createOf(d))
	if err != nil {
		return importView{}, local(err)
	}
	a, err := p.do(ctx, request{method: http.MethodPost, path: "/api/v1/cost/sources/" + segment(d.Source) + "/imports",
		body: bytesBody(body), header: jsonBody, acted: []int{200, 201, 409}, imports: []int{200, 201, 409}})
	if err != nil {
		return importView{}, err
	}
	p.creates++
	p.receives, p.waits = 0, clock.Waits{}
	if a.status == 409 {
		a.imp.State = "quarantined" // a refusal, whatever its body says
		if a.imp.Reason == "" {
			a.imp.Reason = "http_409"
		}
	}
	p.c.log.Info("import", "source", d.Source, "scope", d.Scope, "sequence", d.Sequence, "status", a.status, "import_id", a.imp.ID, "state", a.imp.State, "reason", a.imp.Reason)
	return p.answered(a.imp), nil
}

// receive sends every part that the import does not hold, cut as the import has them, and commits.
func (p *pushRun) receive(ctx context.Context, im importView) (importView, error) {
	d := p.d
	if im.RowsPerPart != 0 && im.RowsPerPart != d.Parts.RowsPerPart && d.RowCount > 0 {
		parts, contentHash, err := d.Respool(ctx, im.RowsPerPart)
		if err != nil {
			return importView{}, local(err)
		}
		if contentHash != d.ContentHash {
			return importView{}, local(errSourceChanged)
		}
		d.Parts = parts
		if err := p.fits(); err != nil {
			return importView{}, err
		}
	}
	conflict := false
	err := walk(d.Parts.FS, p.held, d.Parts.Total(), func(n uint64) error {
		status, err := p.part(ctx, n)
		if err != nil {
			return err
		}
		p.c.log.Info("part", "import_id", p.importID, "part", n, "status", status)
		if conflict = status == 409; conflict {
			return errStop
		}
		return nil
	})
	if err != nil {
		return importView{}, err
	}
	if conflict {
		return p.ask(ctx)
	}
	a, err := p.do(ctx, request{method: http.MethodPost, path: p.path("/commit"), acted: []int{202, 409}, imports: []int{202}})
	if err != nil {
		return importView{}, err
	}
	p.c.log.Info("commit", "import_id", p.importID, "status", a.status)
	if a.status == 409 {
		return p.ask(ctx)
	}
	p.sentCommit, p.waits = true, clock.Waits{}
	return p.answered(a.imp), nil
}

var (
	errStop          = errors.New("stop")
	errSourceChanged = errors.New("the source has changed between two reads of it")
)

// part sends part n.
func (p *pushRun) part(ctx context.Context, n uint64) (status int, err error) {
	parts := p.d.Parts
	i, err := parts.Index(n)
	if err != nil {
		return 0, local(err)
	}
	part, err := parts.Part(i)
	if err != nil {
		return 0, local(err)
	}
	a, err := p.c.do(ctx, request{method: http.MethodPut, path: p.path("/parts/" + strconv.FormatUint(n, 10)),
		body: func() (io.ReadCloser, int64, error) {
			f, err := parts.Open(i)
			return f, part.Size, err
		},
		header: [][2]string{{"Content-Type", "application/vnd.apache.parquet"}, {"X-Pulsus-Part-SHA256", part.SHA256}},
		acted:  []int{200, 409}})
	return a.status, err
}

// fits checks each part against the largest that PulsusDB takes.
func (p *pushRun) fits() error {
	for n := 1; n <= p.d.Parts.Count; n++ {
		part, err := p.d.Parts.Part(n)
		if err != nil {
			return local(err)
		}
		if part.Size > p.c.cfg.MaxPartBytes {
			p.c.log.Error(obs.Input, "error", fmt.Sprintf("a part has %s bytes, more than PulsusDB takes: lower max_rows_per_part", grouped(part.Size)))
			return &Ended{Kind: Error, Reason: "part_size"}
		}
	}
	return nil
}

// replay has PulsusDB load the import again, unless poll_timeout is over.
func (p *pushRun) replay(ctx context.Context) (importView, error) {
	if !p.c.cfg.Clock.Now().Before(p.deadline) {
		return importView{}, errPollTimeout
	}
	a, err := p.do(ctx, request{method: http.MethodPost, path: p.path("/replay"), acted: []int{202}, imports: []int{202}})
	if err != nil {
		return importView{}, err
	}
	p.c.log.Info("replay", "import_id", p.importID, "status", a.status)
	p.waits = clock.Waits{}
	return p.answered(a.imp), nil
}

// wait asks for the import after the next wait, unless that is past poll_timeout.
func (p *pushRun) wait(ctx context.Context) (importView, error) {
	clk := p.c.cfg.Clock
	wait := p.waits.Next()
	if clk.Now().Add(wait).After(p.deadline) {
		return importView{}, errPollTimeout
	}
	if err := clk.Sleep(ctx, wait); err != nil {
		return importView{}, err
	}
	return p.ask(ctx)
}

// ask is the question for the import.
func (p *pushRun) ask(ctx context.Context) (importView, error) {
	a, err := p.do(ctx, request{method: http.MethodGet, path: p.path(""), acted: []int{200}, imports: []int{200}})
	if err != nil {
		return importView{}, err
	}
	if a.imp.State != p.state {
		p.c.log.Info("state", "import_id", p.importID, "state", a.imp.State)
	}
	return p.answered(a.imp), nil
}
