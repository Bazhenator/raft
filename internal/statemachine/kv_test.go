package statemachine

import (
	"encoding/json"
	"testing"
	"time"
)

func apply(t *testing.T, kv *KV, cmd []byte) Result {
	t.Helper()
	return kv.Apply(cmd).(Result)
}

func must(cmd []byte, err error) []byte {
	if err != nil {
		panic(err)
	}
	return cmd
}

func TestJSONEqual(t *testing.T) {
	cases := []struct {
		a, b string
		eq   bool
	}{
		{`{"a":1,"b":[1,2]}`, `{"b":[1,2],"a":1}`, true},
		{`[1,2]`, `[2,1]`, false},
		{`1`, `1.0`, true},
		{`1`, `1e0`, true},
		{`123456789012345678901234567890`, `123456789012345678901234567891`, false},
		{`true`, `1`, false},
		{`false`, `0`, false},
		{`null`, `null`, true},
		{`null`, `0`, false},
		{`null`, `""`, false},
		{`"1"`, `1`, false},
		{`{"a":null}`, `{}`, false},
		{`{"a":{"x":[{"y":1}]}}`, `{"a":{"x":[{"y":1.00}]}}`, true},
	}
	for _, c := range cases {
		if got := jsonEqual(json.RawMessage(c.a), json.RawMessage(c.b)); got != c.eq {
			t.Errorf("jsonEqual(%s, %s) = %v, want %v", c.a, c.b, got, c.eq)
		}
	}
}

func TestCAS(t *testing.T) {
	kv := NewKV()
	raw := func(s string) json.RawMessage { return json.RawMessage(s) }

	if r := apply(t, kv, must(mustCAS("a", raw(`null`), raw(`1`)))); r != NotFound {
		t.Fatalf("missing key: %s", r)
	}
	if _, ok := kv.Get("a"); ok {
		t.Fatal("CAS created a key")
	}

	apply(t, kv, must(EncodePut("a", raw(`null`))))
	if r := apply(t, kv, must(mustCAS("a", raw(`null`), raw(`{"x":1,"y":2}`)))); r != OK {
		t.Fatalf("null -> obj: %s", r)
	}
	if r := apply(t, kv, must(mustCAS("a", raw(`{"x":1}`), raw(`2`)))); r != Mismatch {
		t.Fatalf("mismatch: %s", r)
	}
	if r := apply(t, kv, must(mustCAS("a", raw(`{"y":2,"x":1}`), raw(`true`)))); r != OK {
		t.Fatalf("field order: %s", r)
	}
	if r := apply(t, kv, must(mustCAS("a", raw(`1`), raw(`2`)))); r != Mismatch {
		t.Fatalf("bool vs number: %s", r)
	}
	if v, _ := kv.Get("a"); string(v) != `true` {
		t.Fatalf("value %s", v)
	}
}

func mustCAS(key string, expected, new json.RawMessage) ([]byte, error) {
	return EncodeCAS(key, expected, new)
}

func TestLeases(t *testing.T) {
	const grace = 100 * time.Millisecond
	kv := NewKVWithGrace(grace)
	t0 := time.Unix(1000, 0)
	at := func(d time.Duration) time.Time { return t0.Add(d) }
	lock := func(owner string, ttl time.Duration, now time.Time) Result {
		return apply(t, kv, must(EncodeLock("L", owner, ttl, now)))
	}
	release := func(owner string, version uint64, now time.Time) Result {
		return apply(t, kv, must(EncodeRelease("L", owner, version, now)))
	}

	steps := []struct {
		name string
		got  func() Result
		want Result
	}{
		{"A acquires", func() Result { return lock("A", time.Second, at(0)) }, OK},
		{"B while held", func() Result { return lock("B", time.Second, at(500*time.Millisecond)) }, LeaseHeld},
		{"A renews", func() Result { return lock("A", time.Second, at(900*time.Millisecond)) }, OK},
		{"B after old deadline, lease renewed", func() Result { return lock("B", time.Second, at(1500*time.Millisecond)) }, LeaseHeld},
		{"B in grace period", func() Result { return lock("B", time.Second, at(1950*time.Millisecond)) }, LeaseHeld},
		{"A can't renew after expiry", func() Result { return lock("A", time.Second, at(1950*time.Millisecond)) }, OwnerRetired},
		{"B gets it", func() Result { return lock("B", time.Second, at(1950*time.Millisecond)) }, OK},
		{"A token is retired", func() Result { return lock("A", time.Second, at(1950*time.Millisecond)) }, OwnerRetired},
		{"stale version", func() Result { return release("B", 99, at(2*time.Second)) }, LeaseChanged},
		{"B releases", func() Result { return release("B", 0, at(2*time.Second)) }, OK},
		{"B release again", func() Result { return release("B", 0, at(2*time.Second)) }, OwnerRetired},
		{"B can't reacquire", func() Result { return lock("B", time.Second, at(2*time.Second)) }, OwnerRetired},
		{"C acquires free key", func() Result { return lock("C", time.Second, at(2*time.Second)) }, OK},
		{"unknown owner release", func() Result { return release("D", 0, at(2*time.Second)) }, OwnerRetired},
		{"D retired by release", func() Result { return lock("D", time.Second, at(2*time.Second)) }, OwnerRetired},
	}
	for _, s := range steps {
		if got := s.got(); got != s.want {
			t.Fatalf("%s: %s, want %s", s.name, got, s.want)
		}
	}
}

// A new leader's clock may be behind: time in the state machine never goes back,
// so a lease is not shortened.
func TestLeaseClockNeverGoesBack(t *testing.T) {
	kv := NewKVWithGrace(0)
	t0 := time.Unix(1000, 0)
	apply(t, kv, must(EncodeLock("L", "A", time.Second, t0)))
	// new leader is 5 s behind; for it the lease "started" in the future, it's still held
	if r := apply(t, kv, must(EncodeLock("L", "B", time.Second, t0.Add(-5*time.Second)))); r != LeaseHeld {
		t.Fatalf("got %s", r)
	}
	// renew by the owner with a behind clock uses the state machine's clock (t0)
	if r := apply(t, kv, must(EncodeLock("L", "A", time.Second, t0.Add(-5*time.Second)))); r != OK {
		t.Fatalf("renew: %s", r)
	}
	if l := kv.Leases(); len(l) != 1 || !l[0].ExpiresAt.Equal(t0.Add(time.Second)) {
		t.Fatalf("leases %+v", l)
	}
}

func TestLeasesAndKVAreSeparate(t *testing.T) {
	kv := NewKV()
	apply(t, kv, must(EncodeLock("a", "A", time.Second, time.Unix(1, 0))))
	if _, ok := kv.Get("a"); ok {
		t.Fatal("lock created a KV key")
	}
	apply(t, kv, must(EncodePut("a", json.RawMessage(`1`))))
	if v := kv.LeaseVersion("a", "A"); v != 1 {
		t.Fatalf("put touched the lease: version %d", v)
	}
}
