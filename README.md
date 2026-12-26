# MIT 6.5840 / 6.824 Study Hub (`6.824-golabs-2017`)

[![CI](https://github.com/zhixiangli/6.824-golabs-2017/actions/workflows/ci.yml/badge.svg)](https://github.com/zhixiangli/6.824-golabs-2017/actions/workflows/ci.yml)
[![License: Apache-2.0 (original files)](https://img.shields.io/badge/license-Apache--2.0%20%28original%20files%29-blue.svg)](LICENSE)
[![Go 1.24+](https://img.shields.io/badge/go-1.24%2B-00ADD8.svg)](go.mod)

`6.824-golabs-2017` combines the unmodified MIT 6.824 Spring 2017 starter labs on `master`, completed 4-lab reference implementations on `solution`, original solution-free distributed-systems study guides mapped to current MIT 6.5840, and a zero-dependency streaming Raft log pretty-printer (`cmd/raftlog`).

| Component | Location | What It Provides |
| --- | --- | --- |
| Starter labs | [`master`](https://github.com/zhixiangli/6.824-golabs-2017/tree/master) (`Makefile`, `src/`) | Unmodified MIT 6.824 Spring 2017 starter skeleton (MapReduce, Raft, KVRaft, ShardedKV) |
| Reference solutions | [`solution`](https://github.com/zhixiangli/6.824-golabs-2017/tree/solution) branch | Completed implementations for all 4 Spring 2017 labs |
| Study guides (`Apache-2.0`) | [`docs/`](docs/) | Solution-free [Raft invariants](docs/raft-invariants.md), [debugging triage](docs/debugging-checklist.md), [13 paper notes](docs/paper-notes.md), and [lab architecture](docs/lab-architecture-notes.md) |
| Log visualizer (`Apache-2.0`) | [`cmd/raftlog`](cmd/raftlog/) | Streaming per-peer Go CLI formatter with timestamp deltas, topic filters, and ANSI color |

> **Academic Integrity:** If you are taking MIT 6.5840 / 6.824 (or a similar course), follow the official [collaboration policy](https://pdos.csail.mit.edu/6.824/general.html) and implement each lab on `master` before consulting `solution`.

## Quick Start

**Prerequisites:** Go `1.24+` (with a C compiler for `-race`).

```bash
git clone https://github.com/zhixiangli/6.824-golabs-2017.git
cd 6.824-golabs-2017

# Verify original Go module code (scope to . ./cmd/... because src/ uses legacy GOPATH imports):
go vet . ./cmd/... && go test -race . ./cmd/... && go build . ./cmd/...
```

### Running the 2017 Starter Labs (`master`)

Modern Go defaults to module mode, so pass `GO111MODULE=off` with `GOPATH="$PWD"`:

```bash
GO111MODULE=off GOPATH="$PWD" go test -v labrpc
# Untouched src/mapreduce/master_rpc.go trips go test's default printf vet check:
GO111MODULE=off GOPATH="$PWD" go test -vet=off mapreduce
GO111MODULE=off GOFLAGS=-vet=off bash src/main/test-mr.sh
GO111MODULE=off GOPATH="$PWD" go test -race raft
```

### Streaming Log Pretty-Printer (`cmd/raftlog`)

`cmd/raftlog` reads Raft `DPrintf` logs from stdin or files into per-peer columns with inter-event timestamp deltas while passing unrecognized lines (`go test` banners, `FAIL` lines) through unchanged. It parses Go `log` timestamps (`YYYY/MM/DD HH:MM:SS.ffffff` or `HH:MM:SS`), RFC3339, Go durations (`1.5s`, `421ms`), or bare numeric offsets (`-unit`, default `ms`), plus uppercase/bracketed topic tags and peer tokens (`S0`, `[S0]`, `peer=0`).

```bash
go install github.com/zhixiangli/6.824-golabs-2017/cmd/raftlog@latest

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

Flags: `-peers` (`3`), `-col-width` (`24`, `0` disables indent), `-topics` / `-ignore` (comma-separated, case-insensitive), `-color` (`auto` | `always` | `never`, respects `NO_COLOR`), `-unit` (`ns` | `us` | `100us` | `ms` | `s`), `-header` (`false`).

## Study Roadmap (6.824 Spring 2017 vs. 6.5840)

Current **MIT 6.5840** uses a 5-lab layout: it inserts a single-machine linearizable KV server as Lab 2, shifts Raft/KVRaft/ShardedKV down by one number, and splits Raft snapshots and the RSM layer into separate parts. Official links: [6.5840 Homepage](https://pdos.csail.mit.edu/6.824/index.html) · [Schedule & PDFs](https://pdos.csail.mit.edu/6.824/schedule.html) · [General Info](https://pdos.csail.mit.edu/6.824/general.html) · [Spring 2017 Archive](http://nil.csail.mit.edu/6.824/2017/) (HTTP-only).

| Spring 2017 (`6.824`) | Current (`6.5840`, Spring 2026) | Core Topics |
| --- | --- | --- |
| Lab 1: MapReduce | Lab 1: MapReduce | Coordinator/worker scheduling, intermediate files, crashes, atomic renames |
| *(None)* | Lab 2: Key/Value Server | Single-machine linearizable `Get` / versioned `Put`, client lock, RPC retries |
| Lab 2: Raft (2A-2C) | Lab 3: Raft (3A-3D, incl. snapshots) | Elections, Figure 2 replication, Figure 8 commit rule, persistence, log compaction |
| Lab 3: KV Raft (3A-3B) | Lab 4: Fault-tolerant KV (4A RSM, 4B-4C) | Replicated state machine wrapper, linearizable RPCs, duplicate detection, snapshots |
| Lab 4: Sharded KV (4A-4B) | Lab 5: Sharded KV (5A-5D) | Replicated config controller, shard migration, concurrent reconfig, shard GC |

## Study Guides

Original, solution-free references (zero MIT starter snippets or lab solutions inside `docs/`):

- [Raft Invariants Checklist](docs/raft-invariants.md): figure-by-figure checklist for elections, Figure 2 rules, Figure 8 commit safety, persistence, compaction, and `applyCh` concurrency.
- [Debugging Checklist](docs/debugging-checklist.md): failure-to-root-cause triage matrix, `-race` tips, deadlock stack dumps, and `cmd/raftlog` usage.
- [Core Paper Reading Notes](docs/paper-notes.md): problem, mechanism, trade-offs, and lab links for the 13 indexed papers below.
- [Lab Architecture Notes](docs/lab-architecture-notes.md): component boundaries, state ownership, and concurrency across Labs 1-5.

## Curated Paper Reading List

Official PDFs and reading FAQs live on the [MIT 6.5840 schedule](https://pdos.csail.mit.edu/6.824/schedule.html). Entries marked *prior syllabus* come from earlier offerings.

| Topic | Paper | Authors | Venue / Year |
| --- | --- | --- | --- |
| Batch processing | *MapReduce: Simplified Data Processing on Large Clusters* | Jeffrey Dean, Sanjay Ghemawat | OSDI 2004 |
| Distributed storage | *The Google File System* | Sanjay Ghemawat, Howard Gobioff, Shun-Tak Leung | SOSP 2003 |
| Consensus | *Paxos Made Simple* | Leslie Lamport | ACM SIGACT News 2001 |
| Consensus | *In Search of an Understandable Consensus Algorithm (Extended Version)* | Diego Ongaro, John Ousterhout | USENIX ATC 2014 |
| Consistency | *Linearizability: A Correctness Condition for Concurrent Objects* | Maurice P. Herlihy, Jeannette M. Wing | ACM TOPLAS 1990 |
| Coordination | *ZooKeeper: Wait-free Coordination for Internet-scale Systems* | Patrick Hunt et al. | USENIX ATC 2010 |
| Transactions | *Spanner: Google's Globally-Distributed Database* | James C. Corbett et al. | OSDI 2012 |
| Replication | *Chain Replication for Supporting High Throughput and Availability* | Robbert van Renesse, Fred B. Schneider | OSDI 2004 |
| Replication *(prior syllabus)* | *Object Storage on CRAQ: High-Throughput Chain Replication for Read-Mostly Workloads* | Jeff Terrace, Michael J. Freedman | USENIX ATC 2009 |
| File systems *(prior syllabus)* | *Frangipani: A Scalable Distributed File System* | Chandramohan A. Thekkath, Timothy Mann, Edward K. Lee | SOSP 1997 |
| Cloud databases *(prior syllabus)* | *Amazon Aurora: Design Considerations for High Throughput Cloud-Native Relational Databases* | Alexandre Verbitski et al. | SIGMOD 2017 |
| Caching | *Scaling Memcache at Facebook* | Rajesh Nishtala et al. | NSDI 2013 |
| BFT | *Practical Byzantine Fault Tolerance* | Miguel Castro, Barbara Liskov | OSDI 1999 |

## Common Debugging FAQ

- **`TestFigure8Unreliable2C` (`3C` in 6.5840) fails intermittently:** verify you never advance `commitIndex` directly for a log entry from a previous term (Section 5.4.2 / Figure 8), persist `currentTerm`/`votedFor`/`log` before replying or sending RPCs, ignore stale-term replies, and step down immediately on higher terms.
- **`TestBackup2B` (`3B` in 6.5840) times out:** implement accelerated log backup (conflict term, first index of that term, log length) instead of decrementing `nextIndex` by 1, and only truncate follower logs on an actual index/term conflict (Figure 2, Receiver rule 3).
- **`TestChallenge1Delete` (2017 Lab 4) exceeds state size:** delete migrated-out shard keys after handoff, drop old transfer payloads from snapshots/logs, trigger snapshots after deletion, and avoid retaining backing arrays of compacted slices.
- **Finding races and deadlocks:** run `go test -race -run <TestName> -timeout 120s` (inside `src/raft`, prefix `GO111MODULE=off GOPATH="$(cd ../.. && pwd)"`). Never hold a mutex across RPC calls or blocking `applyCh` sends, and ensure goroutines exit when `killed()`.

## Limitations and Roadmap

- **Spring 2017 starter code:** `src/` is the 4-lab 2017 skeleton; fetch current 5-lab starter code from the MIT `6.5840` pages if taking the latest offering.
- **Educational only:** not a production Raft library (use a maintained consensus library such as `etcd-io/raft` or `hashicorp/raft` in production).
- **Planned (not shipped yet):** `cmd/stresstest` parallel `go test -race` runner saving failing logs.

## License and Links

- **Original study-hub files** (`docs/`, `cmd/`, `go.mod`, `doc.go`, `README.md`, `CONTRIBUTING.md`, `.github/`): [Apache-2.0](LICENSE) (`SPDX-License-Identifier: Apache-2.0`).
- **Unmodified MIT 6.824 Spring 2017 starter courseware** (`Makefile`, `src/`, incl. public-domain Project Gutenberg sample texts): not owned or relicensed by The 6.824-golabs-2017 Authors; see [NOTICE](NOTICE).
- [Contributing](CONTRIBUTING.md) (keep `master` starter files untouched; no solution PRs) · [More projects by @zhixiangli](https://github.com/zhixiangli)
