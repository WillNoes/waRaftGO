package waraft

import (
	"fmt"
	"net"
	"testing"
	"time"
)

func freeAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func TestTCPClusterWithSnapshotCatchup(t *testing.T) {
	addrs := map[string]string{}
	names := []string{"a", "b", "c"}
	for _, n := range names {
		addrs[n] = freeAddr(t)
	}
	parts := map[string]*Partition{}
	for _, n := range names {
		nn, err := NewNetNode(n, addrs, nil)
		if err != nil {
			t.Fatal(err)
		}
		p, err := StartPartition(Options{ID: testID, Self: ident(n), Dir: t.TempDir(), Tuning: testTuning(),
			Distribution: nn, Transport: nn})
		if err != nil {
			t.Fatal(err)
		}
		nn.Register(p)
		parts[n] = p
		t.Cleanup(func() { p.Stop(); nn.Close() })
	}
	// Bootstrap only "a"; "b" and "c" join and are caught up by snapshot.
	a := parts["a"]
	if err := a.Bootstrap(LogPos{Index: 1, Term: 1}, MakeConfig(idents("a")), nil); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 30; i++ {
		if _, err := a.Commit(ctx(t), Put{Key: fmt.Sprintf("k%d", i), Value: "v"}); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range []string{"b", "c"} {
		if _, err := a.AdjustConfig(ctx(t), ConfigAction{Kind: ActionAdd, Peer: ident(n)}, -1); err != nil {
			t.Fatalf("add %s: %v", n, err)
		}
	}
	if _, err := a.Commit(ctx(t), Put{Key: "last", Value: "1"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, 10*time.Second, "tcp replicas converge", func() bool {
		for _, p := range parts {
			m := kv(p)
			if m["last"] != "1" || m["k0"] != "v" {
				return false
			}
		}
		return true
	})
}
