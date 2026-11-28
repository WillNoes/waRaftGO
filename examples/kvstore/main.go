// Command kvstore runs a three-replica WARaft key-value store, either in one
// process (default) or as one replica per process over TCP:
//
//	go run ./examples/kvstore                      # in-process demo
//	go run ./examples/kvstore -node a -peers a=127.0.0.1:7001,b=127.0.0.1:7002,c=127.0.0.1:7003
package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"os"
	"strings"
	"time"

	waraft "github.com/WillNoes/waraft-go"
)

var id = waraft.PartitionID{Application: "kvstore", Table: "kv", Partition: 1}

func tuning() waraft.Tuning {
	return waraft.Tuning{
		ElectionTimeoutMin: 500 * time.Millisecond,
		ElectionTimeoutMax: 1000 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		PreVote:            true,
	}
}

func ident(n string) waraft.Identity { return waraft.Identity{Name: "raft_server_kv_1", Node: n} }

func main() {
	nodeName := flag.String("node", "", "this node's name (TCP mode)")
	peers := flag.String("peers", "", "name=addr,... for every node (TCP mode)")
	dir := flag.String("dir", "", "data directory (default: temp)")
	verbose := flag.Bool("v", false, "verbose Raft logging")
	flag.Parse()
	var lg *slog.Logger
	if *verbose {
		lg = slog.Default()
	}
	if *nodeName == "" {
		inProcessDemo(lg)
		return
	}
	tcpNode(*nodeName, *peers, *dir, lg)
}

func inProcessDemo(lg *slog.Logger) {
	ctx := context.Background()
	network := waraft.NewLocalNetwork()
	nodes := []string{"a", "b", "c"}
	cfg := waraft.MakeConfig([]waraft.Identity{ident("a"), ident("b"), ident("c")})
	parts := map[string]*waraft.Partition{}
	for _, n := range nodes {
		d, _ := os.MkdirTemp("", "waraft-"+n)
		defer os.RemoveAll(d)
		p, err := waraft.StartPartition(waraft.Options{ID: id, Self: ident(n), Dir: d, Tuning: tuning(),
			Distribution: network, Transport: network.Transport(n), Logger: lg})
		if err != nil {
			log.Fatal(err)
		}
		network.Register(p)
		parts[n] = p
		defer p.Stop()
		if err := p.Bootstrap(waraft.LogPos{Index: 1, Term: 1}, cfg, nil); err != nil {
			log.Fatal(err)
		}
	}
	leader := waitLeader(parts)
	fmt.Println("leader elected:", leader.Self())
	for i := 1; i <= 3; i++ {
		must(leader.Commit(ctx, waraft.Put{Key: "greeting", Value: fmt.Sprintf("hello #%d", i)}))
	}
	v := must(leader.Read(ctx, waraft.Get{Key: "greeting"}))
	fmt.Println("linearizable read:", *v.(*string))

	fmt.Println("isolating the leader", leader.Self().Node)
	network.Isolate(leader.Self().Node)
	start := time.Now()
	var next *waraft.Partition
	for next == nil {
		time.Sleep(50 * time.Millisecond)
		for n, p := range parts {
			if n != leader.Self().Node && p.Info().State == waraft.Leader {
				next = p
			}
		}
	}
	fmt.Printf("new leader %s after %v\n", next.Self(), time.Since(start).Round(time.Millisecond))
	must(next.Commit(ctx, waraft.Put{Key: "greeting", Value: "after failover"}))
	network.Heal()
	time.Sleep(300 * time.Millisecond)
	for _, n := range nodes {
		fmt.Printf("  %s: state=%-9s greeting=%q\n", n, parts[n].Info().State,
			parts[n].Storage().(*waraft.MemoryKV).Snapshot()["greeting"])
	}
	cands, _ := next.HandoverCandidates()
	if len(cands) > 0 {
		to, err := next.Handover(cands[0], false)
		if err == nil {
			time.Sleep(300 * time.Millisecond)
			fmt.Printf("handed leadership to %s: state=%s\n", to, parts[to].Info().State)
		}
	}
}

func tcpNode(name, peers, dir string, lg *slog.Logger) {
	addrs := map[string]string{}
	var members []waraft.Identity
	for _, kv := range strings.Split(peers, ",") {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			log.Fatalf("bad -peers entry %q", kv)
		}
		addrs[k] = v
		members = append(members, ident(k))
	}
	if dir == "" {
		dir, _ = os.MkdirTemp("", "waraft-"+name)
	}
	nn, err := waraft.NewNetNode(name, addrs, lg)
	if err != nil {
		log.Fatal(err)
	}
	defer nn.Close()
	p, err := waraft.StartPartition(waraft.Options{ID: id, Self: ident(name), Dir: dir, Tuning: tuning(),
		Distribution: nn, Transport: nn, Logger: lg})
	if err != nil {
		log.Fatal(err)
	}
	nn.Register(p)
	defer p.Stop()
	if p.Info().State == waraft.Stalled {
		_ = p.Bootstrap(waraft.LogPos{Index: 1, Term: 1}, waraft.MakeConfig(members), nil)
	}
	fmt.Printf("node %s listening on %s. Commands: put K V | get K | del K | status | handover [node]\n", name, nn.Addr())
	sc := bufio.NewScanner(os.Stdin)
	for fmt.Print("> "); sc.Scan(); fmt.Print("> ") {
		f := strings.Fields(sc.Text())
		if len(f) == 0 {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		var res any
		var err error
		switch {
		case f[0] == "put" && len(f) == 3:
			res, err = p.Commit(ctx, waraft.Put{Key: f[1], Value: f[2]})
		case f[0] == "get" && len(f) == 2:
			res, err = p.Read(ctx, waraft.Get{Key: f[1]})
		case f[0] == "del" && len(f) == 2:
			res, err = p.Commit(ctx, waraft.Delete{Key: f[1]})
		case f[0] == "status":
			res = p.Info()
		case f[0] == "handover":
			target := ""
			if len(f) > 1 {
				target = f[1]
			}
			res, err = p.Handover(target, false)
		default:
			err = fmt.Errorf("unknown command")
		}
		cancel()
		if s, ok := res.(*string); ok {
			if s == nil {
				res = "(nil)"
			} else {
				res = *s
			}
		}
		if err != nil {
			fmt.Println("error:", err)
		} else {
			fmt.Printf("%+v\n", res)
		}
	}
}

func waitLeader(parts map[string]*waraft.Partition) *waraft.Partition {
	for {
		for _, p := range parts {
			if p.Info().State == waraft.Leader {
				return p
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func must(v any, err error) any {
	if err != nil {
		log.Fatal(err)
	}
	return v
}
