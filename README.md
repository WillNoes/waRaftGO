# waraft-go

A Go port of [WARaft](https://github.com/WhatsApp/waraft), WhatsApp's Raft library for replicated state machines.

It keeps WARaft's architecture and protocol, including the extensions on top of plain Raft. Each replica of a table partition is a small group of actors: a server state machine, a storage applier, shared admission queues and an acceptor API. The log, the state machine, RPC distribution, snapshot transport, labels and metrics can all be swapped out.

## Features

| WARaft (Erlang) | waraft-go |
|---|---|
| `wa_raft_server` (gen_statem: stalled, leader, follower, candidate, disabled, witness) | `server.go` with one goroutine per replica and an unbounded mailbox |
| `wa_raft_acceptor` commit / read / adjust_config | `Partition.Commit`, `CommitLow`, `Read`, `ReadAfter`, `StaleRead`, `AdjustConfig` |
| `wa_raft_queue` high/low commit quotas, apply and read back-pressure | `queue.go` (atomic counters plus an ordered read queue) |
| `wa_raft_log` + `wa_raft_log_ets` | `LogProvider` interface + `MemoryLog` |
| `wa_raft_storage` + `wa_raft_storage_ets` | `StorageProvider` interface, storage actor, `MemoryKV` |
| `wa_raft_durable_state` | CRC-checked, atomically renamed `state` file |
| `wa_raft_distribution` / `wa_raft_transport` | `Distribution` / `SnapshotTransport`, with `LocalNetwork` (in-process, fault injection) and `NetNode` (TCP + gob) |
| `wa_raft_snapshot_catchup` | `catchup.go` (concurrency limit + per-peer back-off) |
| `wa_raft_label`, `wa_raft_metrics`, `wa_raft_info` | `Labeler`, `Metrics`, `Partition.Info()` |

What's implemented:

- Raft basics: elections, replication with pipelining, log conflict truncation, and refusing to truncate committed entries (the replica disables itself instead)
- Pre-vote, check-quorum, startup hold-off, leader-liveness protection on votes, and election weights
- Witnesses: voting replicas that get stubbed entries and keep no data. Also non-voting participants, and single-step membership changes (`add`, `add_witness`, `add_participant`, `promote_participant_if_ready`, `remove`, `remove_membership`, `demote_to_witness`, …) with optional config-index guarding
- Leader handover, including the lease-safe variant (`HandoverProceeding`) when read leases are on
- Linearizable reads via read-index no-ops, optional leader read leases, and `ReadAfter(minIndex)`
- Commit batching, high/low priority, and bounded apply batches with notify-on-drain
- Bootstrap, snapshot install for stalled replicas, log rotation/retention, and disable/enable
- `TriggerElection`, `Promote` (with a force flag), `Resign`, `HandoverCandidates` and `IsPeerReady`

## Quick start

```go
net := waraft.NewLocalNetwork()
p, _ := waraft.StartPartition(waraft.Options{
    ID:           waraft.PartitionID{Application: "app", Table: "test", Partition: 1},
    Self:         waraft.Identity{Name: "raft_server_test_1", Node: "n1"},
    Dir:          "/tmp/waraft-n1",
    Distribution: net,
})
net.Register(p)

// A new partition stays stalled until it is bootstrapped.
cfg := waraft.MakeConfig([]waraft.Identity{p.Self()})
_ = p.Bootstrap(waraft.LogPos{Index: 1, Term: 1}, cfg, nil) // single member, so it becomes leader

_, _ = p.Commit(ctx, waraft.Put{Key: "key", Value: "1000"})
v, _ := p.Read(ctx, waraft.Get{Key: "key"}) // *string "1000"
```

Run the demo (three in-process replicas, leader failover, then handover):

```sh
go run ./examples/kvstore
```

Or run one replica per terminal over TCP:

```sh
go run ./examples/kvstore -node a -peers a=127.0.0.1:7001,b=127.0.0.1:7002,c=127.0.0.1:7003
go run ./examples/kvstore -node b -peers a=127.0.0.1:7001,b=127.0.0.1:7002,c=127.0.0.1:7003
go run ./examples/kvstore -node c -peers a=127.0.0.1:7001,b=127.0.0.1:7002,c=127.0.0.1:7003
```

## Writing your own state machine

Implement `StorageProvider`: `Apply`, `ApplyConfig`, `Read`, `Position`, `Config`, and the snapshot methods. Implement `LogProvider` for a durable log. Like WARaft's ETS providers, `MemoryLog` and `MemoryKV` don't survive a restart, so production use needs durable providers. If commands travel over `NetNode`, register their types with `gob.Register`.

## Differences from the Erlang original

- Processes are goroutines with unbounded mailboxes. `gen_statem` state timeouts, `repeat_state` and `next_event` are reproduced in `server.go`.
- Commands are Go values rather than Erlang terms. The built-in commands are `Noop`, `NoopOmitted` and `ConfigCommand`.
- Tables and partitions are hosted explicitly with `StartPartition` instead of a supervision tree. Per-table config is the `Tuning` struct, and its defaults match WARaft's.
- Log trimming happens synchronously in the server. The leader sends `LeaseEnabled` on handover RPCs whenever read leases are configured.

## Tests

```sh
go test -race ./...
```

The tests cover elections, replication, concurrent commits, failover under isolation, conflict truncation, durable terms, membership changes with snapshot catch-up, config-index guards, handover with and without leases, pre-vote, lease reads, witnesses, disable/enable, snapshot recovery after log trimming, back-pressure, resign/trigger/promote, labels, random message loss with a 5-node cluster, and a TCP cluster.

## License

Apache License 2.0 (see `LICENSE` and `NOTICE`). This is a derivative of WARaft by Meta Platforms, Inc.
