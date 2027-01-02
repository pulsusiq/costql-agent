package pulsustest

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
)

const tenant = "acme"

type stub struct {
	t   *testing.T
	st  *Server
	url string
}

func newStub(t *testing.T) *stub {
	st := New()
	st.AddSource(tenant, ByDaySource)
	hs := httptest.NewServer(st)
	t.Cleanup(hs.Close)
	return &stub{t: t, st: st, url: hs.URL}
}

// TestExchanges is the table that also runs against a PulsusDB (test/e2e).
func TestExchanges(t *testing.T) {
	hs := httptest.NewServer(New())
	defer hs.Close()
	RunExchanges(t, hs.URL, tenant)
}

func (s *stub) do(method, path string, body []byte, hdr ...string) (int, map[string]json.RawMessage) {
	s.t.Helper()
	status, raw, err := Do(s.t.Context(), s.url, tenant, method, path, body, hdr...)
	if err != nil {
		s.t.Fatal(err)
	}
	fields := map[string]json.RawMessage{}
	if err := json.Unmarshal(raw, &fields); err != nil && len(raw) > 0 && raw[0] == '{' {
		s.t.Fatal(err)
	}
	return status, fields
}

// send registers the manifest, creates the bill as id, sends its parts and commits; it answers the import's ID.
func (s *stub) send(bill contractBill, id, sequence string) string {
	s.t.Helper()
	s.do("PUT", byDayPath+"/manifests/1", GoogleManifest)
	status, fields := s.do("POST", byDayPath+"/imports", bill.create(id, "2026-11-15", sequence, nil))
	var importID string
	if err := json.Unmarshal(fields["import_id"], &importID); err != nil || status != 201 {
		s.t.Fatalf("create %s: %d %s", id, status, fields)
	}
	for i, part := range bill.parts {
		if status, fields := s.do("PUT", fmt.Sprintf("/api/v1/cost/imports/%s/parts/%d", importID, i+1), part, "X-Pulsus-Part-SHA256", shaHex(part)); status != 200 {
			s.t.Fatalf("part %d: %d %s", i+1, status, fields)
		}
	}
	if status, fields := s.do("POST", "/api/v1/cost/imports/"+importID+"/commit", nil); status != 202 {
		s.t.Fatalf("commit: %d %s", status, fields)
	}
	return importID
}

func (s *stub) stands(id, state, reason string) {
	s.t.Helper()
	_, fields := s.do("GET", "/api/v1/cost/imports/"+id, nil)
	if string(fields["state"]) != state || string(fields["reason"]) != reason {
		s.t.Errorf("import %s: state %s reason %s, want %s %s", id, fields["state"], fields["reason"], state, reason)
	}
}

func shaHex(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

// What follows is only on the stand-in: PulsusDB does it by itself, and no request brings it about.

func TestLogin(t *testing.T) {
	s := newStub(t)
	s.st.AuthUser, s.st.AuthPass = "agent", "pw"
	status, raw, err := Do(t.Context(), s.url, tenant, "PUT", byDayPath+"/manifests/1", GoogleManifest)
	if err != nil || status != 401 || string(raw) != "unauthorized" {
		t.Errorf("without a login: %d %s %v", status, raw, err)
	}
	if status, _ := s.do("PUT", byDayPath+"/manifests/1", GoogleManifest, "Authorization", "Basic YWdlbnQ6cHc="); status != 201 {
		t.Errorf("with it: %d", status)
	}
}

func TestLoadAndReplay(t *testing.T) {
	now := time.Date(2027, 1, 2, 11, 35, 0, 0, time.UTC)
	s := newStub(t)
	s.st.Now = func() time.Time { return now }
	s.st.SetKnobs(Knobs{LoadStuck: true})
	id := s.send(newContractBill(contractRow("1", true)), "a", "[1,1,1]")
	s.stands(id, `"validated"`, "null")
	if status, _ := s.do("POST", "/api/v1/cost/imports/"+id+"/replay", nil); status != 409 {
		t.Errorf("a replay before the load has failed: %d", status)
	}
	now = now.Add(LoadFor)
	s.stands(id, `"failed"`, `"load"`)
	s.st.SetKnobs(Knobs{})
	status, fields := s.do("POST", "/api/v1/cost/imports/"+id+"/replay", nil)
	if status != 202 || string(fields["state"]) != `"validated"` {
		t.Errorf("replay: %d %s", status, fields)
	}
	s.stands(id, `"published"`, "null")
	if status, fields := s.do("POST", "/api/v1/cost/imports/"+id+"/replay", nil); status != 202 || string(fields["state"]) != `"published"` {
		t.Errorf("the replay again: %d %s", status, fields)
	}
}

func TestExpired(t *testing.T) {
	s := newStub(t)
	s.st.SetKnobs(Knobs{HoldAt: "validated"})
	bill := newContractBill(contractRow("1", true))
	id := s.send(bill, "a", "[1,1,1]")
	s.st.Expire(id)
	s.stands(id, `"failed"`, `"expired"`)
	if status, _ := s.do("POST", "/api/v1/cost/imports/"+id+"/commit", nil); status != 409 {
		t.Errorf("its commit: %d", status)
	}
	s.st.SetKnobs(Knobs{})
	again := s.send(bill, "a", "[1,1,1]")
	s.stands(again, `"published"`, "null")
	if again == id {
		t.Error("the same import")
	}
}

func TestForgottenPart(t *testing.T) {
	s := newStub(t)
	s.st.SetKnobs(Knobs{HoldAt: "committed", Forget: []Forget{{Part: 1}}})
	bill := newContractBill(contractRow("1", true))
	s.do("PUT", byDayPath+"/manifests/1", GoogleManifest)
	s.do("POST", byDayPath+"/imports", bill.create("a", "2026-11-15", "[1,1,1]", nil))
	for _, want := range []int{409, 202} {
		s.do("PUT", "/api/v1/cost/imports/imp-1/parts/1", bill.parts[0], "X-Pulsus-Part-SHA256", shaHex(bill.parts[0]))
		if status, _ := s.do("POST", "/api/v1/cost/imports/imp-1/commit", nil); status != want {
			t.Errorf("commit: %d, want %d", status, want)
		}
	}
}

// TestPublicationIsFenced: a bill that a later one overtook while it waited is quarantined.
func TestPublicationIsFenced(t *testing.T) {
	s := newStub(t)
	s.st.SetKnobs(Knobs{HoldAt: "validated"})
	bill := newContractBill(contractRow("1", true))
	early := s.send(bill, "early", "[1,1,1]")
	s.st.SetKnobs(Knobs{})
	late := s.send(bill, "late", "[1,2,1]")
	s.stands(early, `"quarantined"`, `"stale_sequence"`)
	s.stands(late, `"published"`, "null")
	active := s.st.Active(tenant, ByDaySource, "CostAndUsage", []string{contractAccount, "202611", "2026-11-15"})
	if active.ImportID != late || !slices.Equal(active.Sequence, []uint64{1, 2, 1}) {
		t.Errorf("active %+v", active)
	}
}

// v122Part writes v1.22's two rows with parquet-go directly.
func v122Part(t *testing.T) []byte {
	schema := parquet.NewSchema("CostAndUsage", parquet.Group{
		"BilledCost":        parquet.Optional(parquet.Decimal(12, 38, parquet.FixedLenByteArrayType(16))),
		"ChargePeriodStart": parquet.Optional(parquet.TimestampAdjusted(parquet.Microsecond, true)),
		"ServiceName":       parquet.Optional(parquet.String()),
		"x_AgentRule":       parquet.Optional(parquet.String()),
	})
	dec := func(hexs string) parquet.Value {
		b, _ := hex.DecodeString(hexs)
		return parquet.FixedLenByteArrayValue(b)
	}
	us := int64(1794736800000000) // 2026-11-15T10:00:00Z
	rows := []parquet.Row{
		{dec("00000000000000000000098cb8c52800").Level(0, 1, 0), parquet.Int64Value(us).Level(0, 1, 1), parquet.ByteArrayValue([]byte("Compute Engine")).Level(0, 1, 2), parquet.ByteArrayValue([]byte("R1")).Level(0, 1, 3)},
		{dec("fffffffffffffffffffffffdabf41c00").Level(0, 1, 0), parquet.Int64Value(us).Level(0, 1, 1), parquet.NullValue().Level(0, 0, 2), parquet.ByteArrayValue([]byte("R2")).Level(0, 1, 3)},
	}
	var buf bytes.Buffer
	w := parquet.NewWriter(&buf, schema)
	if _, err := w.WriteRows(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// TestV122Part: the stand-in's own reading of a file, against hashes computed outside the Go code.
func TestV122Part(t *testing.T) {
	digests, faults, err := partDigests(v122Part(t), 1, 1, map[string][2]*big.Int{})
	if err != nil || len(faults) != 0 {
		t.Fatal(err, faults)
	}
	outer := sha256.New()
	for _, digest := range digests {
		outer.Write(digest[:])
	}
	if got := hex.EncodeToString(outer.Sum(nil)); got != "8a9fc4843bf9531e3e27aa129a3d029f2abf90ff78a370bcf0bfc9ac8b528bb2" {
		t.Errorf("content hash %s", got)
	}
}
