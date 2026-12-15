package httptransport

import (
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Bazhenator/raft/internal/models"
	"github.com/Bazhenator/raft/internal/raft"
	"github.com/Bazhenator/raft/internal/service"
)

// fakeHT answers every call with err (or index 7 if err is nil).
type fakeHT struct{ err error }

func (f fakeHT) res() (models.WriteResult, error) {
	if f.err != nil {
		return models.WriteResult{}, f.err
	}
	return models.WriteResult{LeaderLogIndex: 7}, nil
}
func (f fakeHT) Put(models.KeyValue) (models.WriteResult, error)         { return f.res() }
func (f fakeHT) CAS(models.CASInput) (models.WriteResult, error)         { return f.res() }
func (f fakeHT) Lock(models.LockInput) (models.WriteResult, error)       { return f.res() }
func (f fakeHT) Release(models.ReleaseInput) (models.WriteResult, error) { return f.res() }
func (f fakeHT) Get(key string) (models.KeyValue, error) {
	return models.KeyValue{Key: key, Value: json.RawMessage("null")}, f.err
}
func (f fakeHT) Log() []models.KeyValue               { return nil }
func (f fakeHT) Snapshot() map[string]json.RawMessage { return nil }
func (f fakeHT) Leases() []models.LeaseInfo           { return nil }

func TestClientErrors(t *testing.T) {
	timeout := errors.Join(raft.ErrTimeout, errors.New("x"))
	cases := []struct {
		method, path, body string
		err                error
		code               int
		want               string // "error" field, or the body for 200
	}{
		{"POST", "/query", `{"key":"a","value":1}`, nil, 200, `"leader_log_index": 7`},
		{"POST", "/cas", `{"key":"a","expected":null,"new":1}`, service.ErrNotFound, 404, "not_found"},
		{"POST", "/cas", `{"key":"a","expected":1,"new":2}`, service.ErrMismatch, 412, "mismatch"},
		{"POST", "/lock", `{"key":"a","owner_id":"o","ttl":5}`, service.ErrLeaseHeld, 412, "lease_held"},
		{"POST", "/lock", `{"key":"a","owner_id":"o","ttl":5}`, service.ErrOwnerRetired, 412, "owner_retired"},
		{"POST", "/lock", `{"key":"a","owner_id":"o","ttl":5}`, raft.ErrNotReady, 503, "leader_not_ready"},
		{"POST", "/release", `{"key":"a","owner_id":"o"}`, service.ErrLeaseChanged, 412, "lease_changed"},
		{"POST", "/release", `{"key":"a","owner_id":"o"}`, timeout, 503, "apply_timeout"},
		{"POST", "/query", `{"key":"a","value":1}`, raft.ErrOverwritten, 409, "entry_lost"},
		{"POST", "/query", `{"key":"a","value":1}`, &raft.NotLeaderError{LeaderID: -1}, 503, "leader_unknown"},
		{"GET", "/query?key=a", ``, service.ErrNotFound, 404, "not_found"},
		{"GET", "/query?key=a", ``, timeout, 503, "leader_unknown"},
		{"GET", "/query?key=a", ``, nil, 200, `"value": null`},
		{"POST", "/lock", `{"key":"a","owner_id":"o","ttl":0}`, nil, 422, "greater_than"},
		{"POST", "/lock", `{"key":"a","owner_id":"o","ttl":86401}`, nil, 422, "less_than_equal"},
		{"POST", "/lock", `{"key":"","owner_id":"o","ttl":1}`, nil, 422, "string_too_short"},
		{"POST", "/cas", `{"key":"a","new":1}`, nil, 422, "missing"},
	}
	for _, c := range cases {
		h := &handlers{ht: fakeHT{err: c.err}, docs: newAPIDocs(1, map[int]string{1: "127.0.0.1:8001"})}
		w := httptest.NewRecorder()
		h.routes().ServeHTTP(w, httptest.NewRequest(c.method, c.path, strings.NewReader(c.body)))
		if w.Code != c.code || !strings.Contains(w.Body.String(), c.want) {
			t.Errorf("%s %s %v: %d %s, want %d %q", c.method, c.path, c.err, w.Code, w.Body, c.code, c.want)
		}
	}
}

func TestParseLockBody(t *testing.T) {
	in, errs := parseLockBody([]byte(`{"key":"k","owner_id":"o","ttl":"1.5"}`))
	if errs != nil || in.TTL != 1.5 {
		t.Fatalf("numeric string ttl: %+v %+v", in, errs)
	}
	for _, b := range []string{`{"key":"k","owner_id":"o","ttl":true}`, `{"key":"k","owner_id":"o","ttl":"x"}`, `{"key":"k","owner_id":"o","ttl":1e400}`} {
		if _, errs := parseLockBody([]byte(b)); len(errs) != 1 {
			t.Fatalf("%s: %+v", b, errs)
		}
	}
	if _, errs := parseReleaseBody([]byte(`{}`)); len(errs) != 2 {
		t.Fatalf("empty release: %+v", errs)
	}
}
