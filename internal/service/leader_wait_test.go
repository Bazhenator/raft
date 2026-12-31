package service

import (
	"errors"
	"testing"
	"time"

	"github.com/Bazhenator/raft/internal/raft"
)

func TestWithLeader(t *testing.T) {
	unknown := &raft.NotLeaderError{LeaderID: -1}
	known := &raft.NotLeaderError{LeaderID: 2, LeaderAddr: "127.0.0.1:8002"}
	cases := []struct {
		name  string
		errs  []error // answers of consecutive calls, the last one repeats
		want  error
		calls int // 0 = many
	}{
		{"election ends", []error{unknown, raft.ErrNotReady, nil}, nil, 3},
		{"redirect at once", []error{known}, known, 1},
		{"unknown outcome is not repeated", []error{raft.ErrTimeout, nil}, raft.ErrTimeout, 1},
		{"lost entry is not repeated", []error{raft.ErrOverwritten, nil}, raft.ErrOverwritten, 1},
		{"no leader at all", []error{unknown}, unknown, 0},
	}
	for _, c := range cases {
		h := &Hashtable{leaderWait: 100 * time.Millisecond}
		calls := 0
		err := h.withLeader(func() error {
			calls++
			return c.errs[min(calls, len(c.errs))-1]
		})
		if !errors.Is(err, c.want) || (c.calls > 0 && calls != c.calls) || (c.calls == 0 && calls < 2) {
			t.Errorf("%s: err %v, calls %d", c.name, err, calls)
		}
	}
}
