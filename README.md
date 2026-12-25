# MIT 6.5840 / 6.824 Study Hub (`6.824-golabs-2017`)

[![CI](https://github.com/zhixiangli/6.824-golabs-2017/actions/workflows/ci.yml/badge.svg)](https://github.com/zhixiangli/6.824-golabs-2017/actions/workflows/ci.yml)
[![License: Apache-2.0 (original files)](https://img.shields.io/badge/license-Apache--2.0%20%28original%20files%29-blue.svg)](LICENSE)
[![Go 1.24+](https://img.shields.io/badge/go-1.24%2B-00ADD8.svg)](go.mod)

`6.824-golabs-2017` pairs the unmodified MIT 6.824 Spring 2017 starter labs on `master` with an Apache-2.0 Go distributed systems study hub (curriculum mapping to MIT 6.5840, core course papers, invariant and debugging guides, and a streaming `cmd/raftlog` CLI pretty-printer), plus the completed 4-lab reference implementations on the `solution` branch.

## Branches

- [`master`](https://github.com/zhixiangli/6.824-golabs-2017/tree/master) — unmodified MIT 6.824 Spring 2017 starter labs (`Makefile` and `src/`) to practice on, alongside the study guides and `cmd/raftlog`.
- [`solution`](https://github.com/zhixiangli/6.824-golabs-2017/tree/solution) — completed reference solutions for all 4 labs (MapReduce, Raft, KVRaft, ShardedKV).

### Academic Integrity

If you are currently taking **MIT 6.5840 / 6.824** (or an equivalent course), follow the official [collaboration policy](https://pdos.csail.mit.edu/6.824/general.html). Try implementing each lab on `master` first before checking `solution` for comparison.

## Official Course Links

- **Canonical current site:** [MIT 6.5840: Distributed Systems (Spring 2026)](https://pdos.csail.mit.edu/6.824/index.html)
- **Schedule, lectures, and paper PDFs:** [6.5840 Schedule (Spring 2026)](https://pdos.csail.mit.edu/6.824/schedule.html)
- **Course rules and collaboration policy:** [6.5840 General Information](https://pdos.csail.mit.edu/6.824/general.html)
- **Spring 2017 archive:** [MIT 6.824 Spring 2017](http://nil.csail.mit.edu/6.824/2017/) (HTTP-only link from the official homepage; `https://pdos.csail.mit.edu/6.824/index.html` is canonical)

## Study Roadmap (6.824 Spring 2017 vs. 6.5840)

Current **6.5840** uses a **5-lab layout** rather than Spring 2017's 4-lab layout. It inserts a single-machine linearizable key/value server as Lab 2, shifts Raft, KVRaft, and Sharded KV down by one lab number, and breaks Raft log compaction and the KVRaft replicated state machine layer into separate parts.

| Spring 2017 (`6.824`) | Current (`6.5840`, Spring 2026) | Core Topics |
| --- | --- | --- |
| Lab 1: MapReduce | Lab 1: MapReduce | Coordinator/worker scheduling, intermediate files, worker crashes, atomic output renames |
| *(No direct counterpart)* | Lab 2: Key/Value Server | Single-machine linearizable `Get(key)` and versioned `Put(key, value, version)`, client lock, RPC retries over unreliable networks |
| Lab 2: Raft (2A, 2B, 2C: election, log, persistence) | Lab 3: Raft (3A: leader election, 3B: log, 3C: persistence, 3D: log compaction) | Leader election, log replication, Figure 2 and Figure 8 safety rules, persistent state, snapshots |
| Lab 3: KV Raft (3A: without log compaction, 3B: with log compaction) | Lab 4: Fault-tolerant Key/Value Service (4A: RSM, 4B: KV without snapshots, 4C: KV with snapshots) | Replicated state machine wrapper, linearizable client RPCs, duplicate handling, snapshot compaction |
| Lab 4: Sharded KV (4A: Shard Master, 4B: Sharded KV Server) | Lab 5: Sharded Key/Value Service (5A: moving shards, 5B: failed controller, 5C: concurrent configuration changes, 5D: extend solution) | Replicated configuration controller, shard migration between replica groups, concurrent reconfiguration, shard garbage collection |

## Study Guides

Original, solution-free guides (no lab code or MIT starter snippets inside `docs/`):

- [Raft Invariants Checklist](docs/raft-invariants.md) — figure-by-figure checklist covering elections, Figure 2 replication rules, the Figure 8 commit rule, persistence, log compaction, and `applyCh` concurrency.
- [Debugging Checklist](docs/debugging-checklist.md) — triage matrix from common test failures to root causes, plus tips for `-race` reports, deadlock stack dumps, and `cmd/raftlog`.
- [Core Paper Reading Notes](docs/paper-notes.md) — concise problem, mechanism, trade-off, and lab-connection notes for the 13 indexed course papers.
- [Lab Architecture Notes](docs/lab-architecture-notes.md) — high-level component boundaries, data flows, state ownership, and concurrency models across Labs 1–5 (`6.5840` and `6.824`).

## Curated Paper Reading List

Official PDFs and course reading FAQs for the current offering are linked from the [MIT 6.5840 schedule](https://pdos.csail.mit.edu/6.824/schedule.html). Entries marked *prior syllabus* come from earlier 6.824/6.5840 offerings and remain useful companions.

| Topic | Paper | Authors | Venue / Year |
| --- | --- | --- | --- |
| Batch processing | *MapReduce: Simplified Data Processing on Large Clusters* | Jeffrey Dean and Sanjay Ghemawat | OSDI 2004 |
| Distributed storage | *The Google File System* | Sanjay Ghemawat, Howard Gobioff, and Shun-Tak Leung | SOSP 2003 |
| Consensus | *Paxos Made Simple* | Leslie Lamport | ACM SIGACT News, 2001 |
| Consensus | *In Search of an Understandable Consensus Algorithm (Extended Version)* | Diego Ongaro and John Ousterhout | 2014 (USENIX ATC 2014) |
| Consistency | *Linearizability: A Correctness Condition for Concurrent Objects* | Maurice P. Herlihy and Jeannette M. Wing | ACM TOPLAS, 1990 |
| Coordination | *ZooKeeper: Wait-free Coordination for Internet-scale Systems* | Patrick Hunt, Mahadev Konar, Flavio P. Junqueira, and Benjamin Reed | USENIX ATC 2010 |
| Distributed transactions | *Spanner: Google's Globally-Distributed Database* | James C. Corbett et al. | OSDI 2012 |
| Replication | *Chain Replication for Supporting High Throughput and Availability* | Robbert van Renesse and Fred B. Schneider | OSDI 2004 |
| Replication *(prior syllabus)* | *Object Storage on CRAQ: High-Throughput Chain Replication for Read-Mostly Workloads* | Jeff Terrace and Michael J. Freedman | USENIX ATC 2009 |
| File systems *(prior syllabus)* | *Frangipani: A Scalable Distributed File System* | Chandramohan A. Thekkath, Timothy Mann, and Edward K. Lee | SOSP 1997 |
| Cloud databases *(prior syllabus)* | *Amazon Aurora: Design Considerations for High Throughput Cloud-Native Relational Databases* | Alexandre Verbitski et al. | SIGMOD 2017 |
| Caching | *Scaling Memcache at Facebook* | Rajesh Nishtala et al. | NSDI 2013 |
| Byzantine fault tolerance | *Practical Byzantine Fault Tolerance* | Miguel Castro and Barbara Liskov | OSDI 1999 |

## Quick Start & Verification

**Prerequisites:** Go `1.24+` (with a C compiler installed for `-race`).

```bash
git clone https://github.com/zhixiangli/6.824-golabs-2017.git
cd 6.824-golabs-2017
go vet . ./cmd/... && go test -race . ./cmd/... && go build . ./cmd/...
```

The root package ([doc.go](doc.go)) is a package-doc placeholder (`[no test files]`), and `cmd/raftlog` runs the CLI unit tests under the race detector. Scope Go module commands to `. ./cmd/...` because `src/` uses legacy GOPATH-style imports (such as `"labrpc"`).

### Running the 2017 Starter Labs

Modern Go defaults to module mode, so pass `GO111MODULE=off` with `GOPATH` set to the repository root when running the unmodified Spring 2017 labs on `master`:

```bash
GO111MODULE=off GOPATH="$PWD" go test -v labrpc
# Lab 1 (mapreduce) also needs -vet=off because untouched src/mapreduce/master_rpc.go
# trips go test's default printf vet check:
GO111MODULE=off GOPATH="$PWD" go test -vet=off mapreduce
GO111MODULE=off GOFLAGS=-vet=off bash src/main/test-mr.sh
# Run another lab package (for example Raft):
GO111MODULE=off GOPATH="$PWD" go test -race raft
```

### Streaming Log Pretty-Printer (`cmd/raftlog`)

`cmd/raftlog` reads `DPrintf` logs line by line from stdin or file arguments (use `-` for stdin), formats parsed entries into per-peer columns with timestamp deltas between emitted lines, and passes unrecognized lines (such as `go test` banners and `FAIL` output) through unchanged. It accepts Go `log` timestamps (`YYYY/MM/DD HH:MM:SS.ffffff` or `HH:MM:SS`), RFC3339, Go durations (`1.5s`, `421ms`), or bare numeric offsets (scaled by `-unit`, default `ms`), followed by an uppercase topic tag (or `[topic]`) and/or peer token (`S0`, `[S0]`, `peer=0`).

Install or run directly with Go:

```bash
go run ./cmd/raftlog -peers 3 -header -ignore TIMR raft.log
# or install to $GOBIN:
go install github.com/zhixiangli/6.824-golabs-2017/cmd/raftlog@latest
```

Example:

```bash
printf '000010 VOTE S0 T1 start election\n000011 TIMR S1 tick\n000012 VOTE S1 T1 granted to S0\n000015 VOTE S2 T1 granted to S0\n000016 LEAD S0 T1 won election\n' \
  | go run ./cmd/raftlog -peers 3 -header -col-width 18 -ignore TIMR
```

```text
TIME          DELTA S0                S1                S2
    10.0ms     +0ms VOTE S0 T1 start election
    12.0ms     +2ms                   VOTE S1 T1 granted to S0
    15.0ms     +3ms                                     VOTE S2 T1 granted to S0
    16.0ms     +1ms LEAD S0 T1 won election
```

Key flags:

- `-peers` (default `3`): number of peer columns printed by `-header` (higher peer IDs still indent to their own column).
- `-col-width` (default `24`): spaces per peer column (`0` disables indentation).
- `-topics` / `-ignore`: comma-separated topic allowlist and denylist (case-insensitive).
- `-color` (default `auto`): `auto` (ANSI on TTY unless `NO_COLOR` is set), `always`, or `never`.
- `-unit` (default `ms`): unit for bare numeric timestamps (`ns`, `us`, `100us`, `ms`, `s`).
- `-header` (default `false`): print the `TIME DELTA S0 S1 ...` header before the first parsed event.

### Roadmap (Not Yet Shipped)

Planned follow-ups that are **not** implemented yet:

- `cmd/stresstest`: parallel Go test runner that executes `go test -race` across multiple workers and saves failing logs.

## When NOT to Use

- **You want the current 5-lab MIT `6.5840` starter code.** `src/` here is the classic Spring 2017 `6.824` 4-lab skeleton; fetch the latest starter repository from the official `6.5840` lab pages if you are following the current offering.
- **You need a production Raft library.** This repository is a study hub, not a consensus engine. Use a maintained library such as `etcd-io/raft` or `hashicorp/raft` in production systems.
- **You need a parallel stress-test runner today.** `cmd/raftlog` is included for formatting logs, while `cmd/stresstest` is a planned follow-up and has not been shipped yet.
- **You want a substitute for the course handouts or papers.** Use this page alongside the official `6.5840` specs and the primary papers (especially Raft Figure 2 and Section 5.4.2).

## FAQ

### Where are the starter labs and solutions?

The unmodified MIT 6.824 Spring 2017 starter labs (`Makefile` and `src/`) live on `master` alongside the study guides and `cmd/raftlog` so you can practice directly. Completed reference solutions for all 4 labs live on the separate `solution` branch. If you are enrolled in a course using these labs, respect the [MIT 6.5840 / 6.824 collaboration policy](https://pdos.csail.mit.edu/6.824/general.html) and solve them on `master` first.

### How do MIT 6.824 lab numbers map to 6.5840?

MIT renumbered `6.824` to `6.5840` and switched from 4 labs to 5 by adding a single-machine Key/Value server as Lab 2. Raft moved from Lab 2 (2A to 2C) to Lab 3 (3A to 3D, splitting out log compaction), KV Raft moved from Lab 3 to Lab 4 (4A to 4C), and Sharded KV moved from Lab 4 to Lab 5 (5A to 5D). Several test names shifted alongside the numbering (for example, `TestBackup2B` became `TestBackup3B`, and `TestFigure8Unreliable2C` became `TestFigure8Unreliable3C`).

### Why does `TestFigure8Unreliable2C` fail intermittently?

`TestFigure8Unreliable2C` (now `TestFigure8Unreliable3C` in 6.5840) runs 5 Raft peers with repeated crashes, restarts, dropped or delayed RPCs, and long reordering. Common root causes include:

- Advancing `commitIndex` directly for a log entry from a **previous** term after counting replicas, violating Raft Section 5.4.2 (Figure 8). A leader may only advance `commitIndex` directly for an entry from its `currentTerm`.
- Forgetting to persist `currentTerm`, `votedFor`, and `log` before replying to RPCs or sending `RequestVote` / `AppendEntries` requests.
- Processing stale RPC replies whose term is older than `currentTerm`, or failing to step down immediately when observing a higher term.
- Applying uncommitted entries or losing track of `lastApplied` across restarts.

### Why does `TestBackup2B` time out or fail to reach agreement?

`TestBackup2B` (now `TestBackup3B` in 6.5840) partitions a leader and appends dozens of uncommitted commands before electing a new leader, producing long divergent follower logs. Decrementing `nextIndex` by `1` per rejected `AppendEntries` RPC is too slow to catch up before the test deadline. Implement the accelerated log-backup optimization outlined at the end of Raft Section 5.3 (returning conflict hints such as the conflicting term, first index of that term, and log length). Also verify you only truncate a follower's log when an existing entry actually conflicts with a new one (same index, different term), not when a delayed `AppendEntries` arrives containing a prefix of already-matching entries (Figure 2, Receiver rule 3).

### Why does `TestChallenge1Delete` fail in ShardKV?

In Spring 2017 Lab 4, the optional `TestChallenge1Delete` test forces a snapshot after every log entry (`maxraftstate = 1`), writes 30 values of 1,000 bytes each, moves shards across replica groups, and checks that the combined persisted Raft state plus snapshot size across all servers stays within the expected bound. Common causes of failure are:

- Leaving migrated-out shard keys in the server's state map after a handoff completes.
- Keeping stale copies of old shard data or shard-transfer payloads inside Raft snapshots or logs.
- Failing to trigger a new snapshot after deleting a shard, or keeping references to large pre-snapshot slices in Raft's persisted log.

### How can I track down races, deadlocks, or livelocks with `go test -race`?

Run failing tests in your own lab checkout with the race detector enabled and a bounded timeout so Go prints full goroutine stack traces on a hang instead of waiting indefinitely:

```bash
go test -race -run TestFigure8Unreliable2C -timeout 120s
```

Inside this repository's `src/raft` directory, run it with `GO111MODULE=off GOPATH="$(cd ../.. && pwd)"` prefixed (matching [Running the 2017 Starter Labs](#running-the-2017-starter-labs)).

When debugging deadlocks or livelocks, avoid holding a mutex while making RPC calls or blocking on sends to `applyCh`, keep lock acquisition order consistent between the KV layer and Raft, and make sure background goroutines check `killed()` and exit promptly without racing on shared fields.

## Contributing & Related Links

- See [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull request (keep `master` starter files untouched; no solution PRs).
- More projects by the author: [github.com/zhixiangli](https://github.com/zhixiangli).

## License

Original study-hub files in this repository (such as `docs/`, `cmd/`, `go.mod`, `doc.go`, `README.md`, `CONTRIBUTING.md`, and `.github/`) are licensed under the **Apache License 2.0** (`SPDX-License-Identifier: Apache-2.0`); see [LICENSE](LICENSE). Unmodified MIT 6.824 Spring 2017 starter courseware (`Makefile` and `src/`, including public-domain Project Gutenberg sample texts) restored on `master` and retained in prior git history is not owned or relicensed by The 6.824-golabs-2017 Authors; see [NOTICE](NOTICE) for full scope details.
