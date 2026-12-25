# MIT 6.5840 / 6.824 Study Hub (`6.824-golabs-2017`)

[![CI](https://github.com/zhixiangli/6.824-golabs-2017/actions/workflows/ci.yml/badge.svg)](https://github.com/zhixiangli/6.824-golabs-2017/actions/workflows/ci.yml)
[![License: Apache-2.0 (post-pivot)](https://img.shields.io/badge/license-Apache--2.0%20%28post--pivot%29-blue.svg)](LICENSE)
[![Go 1.24+](https://img.shields.io/badge/go-1.24%2B-00ADD8.svg)](go.mod)
[![Solution-Free](https://img.shields.io/badge/policy-solution--free-brightgreen.svg)](#academic-integrity)

`6.824-golabs-2017` is an Apache-2.0 Go distributed systems study hub that maps the classic MIT 6.824 Spring 2017 labs to the current MIT 6.5840 curriculum, indexes core course papers, and documents common Raft, KVRaft, and ShardKV failure modes without hosting lab solutions.

## Academic Integrity

> **Solution-free by design to respect MIT 6.5840 / 6.824 collaboration policy.**

This repository originally began from the MIT 6.824 Spring 2017 starter files (the course has since been renumbered to **6.5840**). Starter code and lab solutions are not hosted here. Earlier git history prior to the pivot retains unmodified Spring 2017 starter courseware; see [NOTICE](NOTICE) for details.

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
go vet ./... && go test -race ./...
```

Because the repository currently contains only `go.mod`, a package-doc placeholder ([doc.go](doc.go)) so the module matches a Go package, and documentation (no runnable commands or test files yet), `go vet` prints nothing, `go test -race` prints:

```text
?   	github.com/zhixiangli/6.824-golabs-2017	[no test files]
```

and the combined command exits with status `0`.

### Roadmap (Not Yet Shipped)

Planned follow-ups that are **not** implemented yet:

- `cmd/raftlog`: standalone Go CLI to format per-peer Raft `DPrintf` logs into aligned columns with topic filtering and timestamp diffs.
- `cmd/stresstest`: parallel Go test runner that executes `go test -race` across multiple workers and saves failing logs.
- `docs/`: dedicated Raft invariant checklists, debugging guides, and paper notes.

## Comparison with Related Resources

| Resource | License / Terms | Format / Language | Dependencies | Key Capability | Maintenance |
| --- | --- | --- | --- | --- | --- |
| `zhixiangli/6.824-golabs-2017` (this repo) | `Apache-2.0` (post-pivot files; see [NOTICE](NOTICE)) | Markdown, Go module (`1.24+`) | Go toolchain (stdlib only) | 6.824-to-6.5840 roadmap, curated paper index, failure-mode FAQ (debugging CLIs planned) | Active study hub (docs and module scaffold today) |
| [Official MIT 6.5840 site](https://pdos.csail.mit.edu/6.824/index.html) | Courseware (no public lab solutions) | HTML, PDFs, Go starter code | Go toolchain | Authoritative lectures, schedule, paper PDFs/FAQs, lab specs, and starter tests | Updated by MIT staff each term (Spring 2026 live) |
| [Students' Guide to Raft](https://thesquareplanet.com/blog/students-guide-to-raft/) (Jon Gjengset) | Blog post (no explicit OSS license listed) | Long-form HTML article | None | Practical walkthrough of Raft Figure 2 pitfalls, locking, and implementation traps | Published Mar 2016; public git revision history |
| [TLA+ Raft spec](https://github.com/ongardie/raft.tla) (`ongardie/raft.tla`) | `CC BY 4.0` (per repo README) | TLA+ specification | TLA+ Toolbox / TLC (to run model checks) | Formal executable Raft specification written by Diego Ongaro | Occasional updates (last pushed Feb 2025) |

## When NOT to Use

- **You want lab solutions or MIT starter code.** Both are intentionally omitted to respect MIT's collaboration policy. Fetch official starter code from the `6.5840` lab pages.
- **You need a production Raft library.** This repository is a study hub, not a consensus engine. Use a maintained library such as `etcd-io/raft` or `hashicorp/raft` in production systems.
- **You expect runnable Go debugging CLIs today.** `cmd/raftlog` and `cmd/stresstest` are planned follow-ups and have not been shipped yet.
- **You want a substitute for the course handouts or papers.** Use this page alongside the official `6.5840` specs and the primary papers (especially Raft Figure 2 and Section 5.4.2).

## FAQ

### Why are no lab solutions posted here?

MIT 6.5840 (and 6.824 before it) asks students not to publish lab solutions on public GitHub so future students can complete the assignments independently. This repository was pivoted to keep only solution-free study material on `master`.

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

When debugging deadlocks or livelocks, avoid holding a mutex while making RPC calls or blocking on sends to `applyCh`, keep lock acquisition order consistent between the KV layer and Raft, and make sure background goroutines check `killed()` and exit promptly without racing on shared fields.

## Contributing & Related Links

- See [CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull request (no lab solutions or MIT starter code).
- More projects by the author: [github.com/zhixiangli](https://github.com/zhixiangli).

## License

Post-pivot original files in this repository are licensed under the **Apache License 2.0** (`SPDX-License-Identifier: Apache-2.0`); see [LICENSE](LICENSE). Earlier git history prior to the pivot retains unmodified MIT 6.824 Spring 2017 starter courseware (including public-domain Project Gutenberg sample texts), which is not owned or relicensed by Zhixiang Li; see [NOTICE](NOTICE) for full scope details.
