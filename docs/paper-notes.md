# Core Paper Reading Notes

Concise, original reading notes for the papers indexed in the [README](../README.md#curated-paper-reading-list) for MIT 6.5840 and 6.824. Each entry captures the problem solved, core mechanism, main trade-offs, and connection to the course labs.

These notes supplement—and do not replace—reading the original PDFs and lecture FAQs linked from the [official 6.5840 schedule](https://pdos.csail.mit.edu/6.824/schedule.html). Entries marked *(prior syllabus)* appeared in earlier offerings and remain strong companions.

## Reading Tips

- **Pin down the fault model first.** Notice whether a paper assumes crash-stop (fail-stop), crash-recovery (disk survives), network partitions (asynchronous), or arbitrary/Byzantine faults.
- **Check what the paper intentionally does *not* handle.** Many systems leave a single coordinator as a non-replicated failure point (MapReduce, GFS's original master) or relax consistency (GFS record append, ZooKeeper reads, Memcache).
- **Read the course FAQ before or right after the paper.** The 6.5840 lecture FAQs target the exact edge cases tested in labs and exams.

---

## 1. MapReduce (Dean & Ghemawat, OSDI 2004)

- **Problem:** Let engineers run large-scale data-parallel batch jobs across thousands of unreliable commodity machines without writing custom code for partitioning, RPCs, scheduling, or fault recovery.
- **Core mechanism:** Split input into `M` map tasks and `R` reduce partitions. A single coordinator assigns tasks to workers. Map workers write `R` local intermediate files; reduce workers pull their partition via RPC, sort by key, and write output via atomic temporary-file renames. Failed or slow workers (stragglers) are handled by re-executing tasks (including *backup tasks* near the end of a job).
- **Trade-offs & limits:** Relies on deterministic `Map` and `Reduce` functions so re-execution produces equivalent results (non-deterministic tasks yield weaker, per-partition consistency). Poor fit for iterative/interactive workloads or tiny jobs because of disk barriers between phases. In the paper's original design, coordinator failure aborts the job (mitigable via periodic checkpoints).
- **Lab connection:** Directly mirrors **Lab 1** (coordinator task state machine, worker crashes, atomic file rename, map-to-reduce barrier).

## 2. The Google File System — GFS (Ghemawat, Gobioff & Leung, SOSP 2003)

- **Problem:** Provide a high-throughput, fault-tolerant distributed file system on commodity hardware optimized for multi-gigabyte files, sequential reads, and concurrent appends rather than POSIX small-file workloads.
- **Core mechanism:** Separate metadata from data. A single master holds the namespace, file-to-chunk mapping, and chunk locations (rebuilt by polling chunkservers on startup), storing files as fixed 64 MB chunks replicated (typically 3×) on chunkservers. Clients cache chunk locations and stream data directly to chunkservers, pipelining writes along a chain to saturate NIC bandwidth. For mutations, the master grants a time-bounded lease (60 s) to one *primary* replica, which serializes writes across secondaries.
- **Trade-offs & limits:** Sacrifices strict POSIX consistency for throughput. Concurrent *record appends* execute *at least once* at a primary-chosen offset, so regions can be consistent (all replicas identical) yet *undefined* (interleaved), and retries can leave duplicates or padding gaps—pushing deduplication and checksums onto applications. The single master eventually hits memory and RPC bottlenecks (and split-brain risk requires strict lease-timeout invariants).
- **Lab connection:** Motivates why later systems (HDFS, Colossus, Raft/Lab 3) replace ad-hoc primary-backup metadata with consensus-backed replication, and contrasts GFS's relaxed consistency with KVRaft's linearizability.

## 3. Paxos Made Simple (Lamport, 2001)

- **Problem:** Achieve consensus on a single value (and by extension, a sequence of log entries via Multi-Paxos) among asynchronous processes that may crash and recover, with message loss, delay, and duplication.
- **Core mechanism:** Two-phase quorum protocol among proposers and acceptors using totally ordered proposal numbers `n`:
  1. **Prepare(`n`) / Promise:** An acceptor promises never to accept proposals numbered `< n` and returns the highest-numbered proposal it has already accepted, if any.
  2. **Accept(`n`, `v`) / Accepted:** After receiving promises from a majority, the proposer must pick the value of the highest-numbered accepted proposal returned (or choose its own if none). Acceptors accept unless they have promised a higher `n`.
  Because any two majorities intersect, a chosen value is guaranteed to be seen and preserved by every subsequent higher-numbered proposal.
- **Trade-offs & limits:** Single-decree Paxos can suffer *dueling proposers* (livelock) without a distinguished proposer (leader) or randomized backoff (FLP impossibility). The paper leaves practical Multi-Paxos details—leader election, log compaction, gap filling, and dynamic membership—mostly to the implementer.
- **Lab connection:** Theoretical foundation behind Raft (Lab 3) and Spanner's Paxos groups. Comparing Paxos's Prepare phase to Raft's `RequestVote` clarifies why both rely on intersecting quorums plus a "carry forward the most recent value" rule.

## 4. Raft — Extended Version (Ongaro & Ousterhout, 2014)

- **Problem:** Design a consensus algorithm equivalent to Multi-Paxos in fault tolerance and efficiency, but decomposed into cleaner subproblems so engineers can understand and implement it correctly.
- **Core mechanism:** Decomposes consensus into **leader election**, **log replication**, and **safety**, backed by a strong leader (log entries flow strictly from leader to followers) and monotonically increasing terms. Uses an election restriction (§5.4.1) ensuring only a server with an at-least-as-up-to-date log can win a majority, and restricts direct commits to entries from the leader's `currentTerm` (§5.4.2, Figure 8). The extended version adds log compaction via snapshots (§7) and linearizable client interaction (§8).
- **Trade-offs & limits:** Unlike flexible Paxos, Raft's election restriction prevents electing an arbitrary server and backfilling missing entries—simplifying log flow at the cost of occasional extra election rounds. Single-leader replication limits write throughput to one node per Raft group (motivating sharding in Lab 5).
- **Lab connection:** Exact specification for **6.824 Lab 2 / 6.5840 Lab 3**. See [Raft Invariants Checklist](raft-invariants.md) for the rule-by-rule breakdown.

## 5. Linearizability (Herlihy & Wing, ACM TOPLAS 1990)

- **Problem:** Give a precise, composable correctness condition for concurrent shared objects when operations execute over overlapping time intervals rather than instantaneously.
- **Core mechanism:** A concurrent execution history is *linearizable* if every completed operation (and some subset of in-flight operations) can be assigned a single atomic *linearization point* between its invocation and response such that the resulting sequential history obeys the object's sequential specification. Crucially, linearizability is **local (composable)**: a system is linearizable if and only if each individual object is linearizable.
- **Trade-offs & limits:** Strictly stronger than sequential consistency (which ignores real-time ordering between non-overlapping operations from different clients) and distinct from serializability (which covers *multi-object* transactions without requiring real-time order). Enforcing linearizability across geo-distributed replicas incurs at least one cross-replica round-trip on the critical path (or bounded clock waits, as in Spanner).
- **Lab connection:** Directly defines what the Porcupine linearizability checker validates in **6.5840 Lab 2** and **KVRaft (Lab 4 / 6.824 Lab 3)**—including why stale reads from a partitioned old leader violate linearizability.

## 6. ZooKeeper (Hunt et al., USENIX ATC 2010)

- **Problem:** Provide a wait-free, highly available, high-read-throughput coordination kernel (for configuration, naming, leader election, and group membership) without exposing brittle blocking lock primitives directly over unreliable networks.
- **Core mechanism:** Exposes a hierarchical file-like namespace of *znodes* (regular, *ephemeral* tied to client session leases, and *sequential* monotonically numbered) plus one-time *watches* for change notifications. Uses an atomic broadcast protocol (Zab) to order all writes through a single leader, while serving reads locally from whichever follower a client is connected to.
- **Consistency guarantees:** **Linearizable writes** plus **FIFO client order** (a client sees its own writes and monotonic server state, even when failing over to another replica via `zxid` tracking). Reads may be slightly stale unless preceded by a `sync` operation. Because watches are one-time and delivered before subsequent notifications, clients must re-read and re-register watches to avoid missing updates.
- **Trade-offs & limits:** Serving reads locally scales read-heavy workloads linearly with followers, at the cost of non-linearizable default reads (which breaks "hidden channel" patterns where client A tells client B out-of-band to read a just-written znode unless B calls `sync`).
- **Lab connection:** Contrasts directly with KVRaft (where `Get` *is* linearizable) and shows how a small replicated service can coordinate larger systems (like ShardKV's configuration controller).

## 7. Spanner (Corbett et al., OSDI 2012)

- **Problem:** Deliver a globally distributed, sharded database supporting **externally consistent** (linearizable + serializable) general-purpose transactions and lock-free, consistent read-only snapshots across datacenters.
- **Core mechanism:** Partition data into tablets, each replicated via a Paxos group. Run two-phase locking (2PL) within groups and two-phase commit (2PC) across groups, layering both coordinator and participant state on Paxos so 2PC does not block on single-machine crashes. Assign monotonically ordered commit timestamps using **TrueTime**, a GPS + atomic-clock API returning a bounded interval `[earliest, latest]` with half-width `ε`. For read-write transactions, Spanner performs a **commit wait** (`2ε`) until `TT.now().earliest > commitTimestamp` before revealing locks or returning to the client. Read-only transactions execute lock-free at a chosen timestamp once the local replica is caught up (`safe time`).
- **Trade-offs & limits:** External consistency requires specialized hardware (GPS antennas and atomic clocks) to keep `ε` tiny (a few milliseconds); larger uncertainty directly inflates write commit latency. Cross-shard read-write transactions remain slower than single-shard operations because of 2PC round-trips.
- **Lab connection:** Extends **ShardKV (Lab 5)**—independent consensus-backed replica groups—by adding cross-shard transactions and external consistency.

## 8. Chain Replication (van Renesse & Schneider, OSDI 2004)

- **Problem:** Replicate fail-stop storage servers with strong consistency (linearizability) while maximizing throughput and keeping the read path minimal.
- **Core mechanism:** Arrange replicas linearly: `Head -> Middle ... -> Tail`. All updates enter at the **head** and propagate sequentially down the chain; once the **tail** applies an update, it is committed and the tail replies directly to the client. All queries go directly to the **tail**. A separate Paxos-replicated master detects failures (fail-stop) and reconfigures the chain (removing a failed head/middle/tail, or appending a newly synced server at the tail).
- **Trade-offs & limits:** Splits client traffic (writes hit head, reads hit tail) and achieves linearizable reads in one hop at the tail without contacting other replicas. However, write latency grows linearly with chain length `N`, a single slow replica stalls the whole chain, and the protocol assumes an accurate fail-stop detector—a network partition causing the master to prematurely drop a live tail risks stale reads (unlike Raft's quorum-based fencing).
- **Lab connection:** Useful contrast with Raft's star topology (leader broadcasts in parallel, single RTT to majority, self-fencing via terms rather than an external fail-stop master).

## 9. CRAQ *(prior syllabus)* (Terrace & Freedman, USENIX ATC 2009)

- **Problem:** Remove the single-tail read bottleneck of Chain Replication for read-mostly workloads while preserving strong consistency (and optionally offering bounded-staleness/eventual reads).
- **Core mechanism:** Each node stores multiple versions of an object marked either **clean** (acknowledged by the tail) or **dirty** (in flight from head to tail). Any node can serve a read locally if its latest version is *clean*. If a node's latest version is *dirty*, it sends a lightweight *version query* to the tail to learn the latest committed version number, then returns that version locally (avoiding shipping the full payload from the tail).
- **Trade-offs & limits:** Scales read throughput across all `N` replicas when writes are infrequent, and amortizes large object payloads even under writes. Under write-heavy workloads, dirty hits trigger extra tail queries and add overhead compared to plain Chain Replication.
- **Lab connection:** Highlights the exact cost of scaling strongly consistent reads vs. ZooKeeper's stale-local-read trade-off and Raft's leader-only reads.

## 10. Frangipani *(prior syllabus)* (Thekkath, Mann & Lee, SOSP 1997)

- **Problem:** Build a coherent, scalable distributed file system without running a central file-server bottleneck, presenting a unified POSIX-like filesystem across cooperating workstations.
- **Core mechanism:** Layered on top of **Petal**, a distributed virtual disk providing shared, replicated block storage. Each workstation runs a Frangipani kernel module that reads/writes Petal directly and caches blocks locally. Coherence is enforced by a distributed **lock service** granting read/write locks on files/directories (using leases and lock-revocation callbacks). Before releasing a revoked lock, a workstation flushes dirty data back to Petal. Each workstation writes its own write-ahead metadata log (WAL) inside Petal so any surviving workstation can replay a crashed peer's log during recovery.
- **Trade-offs & limits:** Clean separation between shared storage (Petal) and filesystem logic makes scaling easy, and logging metadata rather than whole blocks cuts traffic. However, lock contention and forced flush-on-revoke add latency under heavy write sharing, and Frangipani assumes trusted workstations within one administrative domain (no malicious clients corrupting Petal).
- **Lab connection:** Classic demonstration of **distributed locking with leases**, write-ahead logging, and decoupled storage—ideas echoed in Lab 2's distributed lock and modern cloud databases like Aurora.

## 11. Amazon Aurora *(prior syllabus)* (Verbitski et al., SIGMOD 2017)

- **Problem:** Eliminate the network and I/O amplification of traditional replicated relational databases, where primary nodes ship full dirty data pages, double-write buffers, and checkpoints over the network to mirrored storage.
- **Core mechanism:** *"The log is the database."* Decouple stateless SQL/query compute instances from a distributed, multi-tenant, log-structured storage tier. The primary ships only compact redo log records to **6 storage nodes across 3 Availability Zones** (2 per AZ), waiting for a write quorum `V_w = 4` (read quorum `V_r = 3`, so `V_w + V_r > 6` and `V_w > 3`). Storage nodes asynchronously peer-gossip missing log records and materialize/coalesce data pages on demand in the background, turning crash recovery from a slow single-threaded log replay into parallel, instantaneous reconstruction of the consistent volume durable LSN (VDL).
- **Trade-offs & limits:** Survives losing an entire AZ plus one additional node (`2 + 1 = 3`) for reads and an entire AZ (`2`) for writes, while cutting network I/O dramatically and removing checkpoint stalls. Trades a much more specialized, database-aware storage layer (and read replicas remain asynchronously consistent, lagging by a few milliseconds).
- **Lab connection:** Shows how separating log durability from state-machine materialization generalizes Raft's replicated log + snapshot model.

## 12. Scaling Memcache at Facebook (Nishtala et al., NSDI 2013)

- **Problem:** Serve billions of requests per second for a read-dominated social graph backed by MySQL, keeping latency low while avoiding database overload and subtle stale-cache anomalies across regions.
- **Core mechanism:** Operates as a demand-filled **look-aside cache** (clients read Memcache, fall back to MySQL on miss, populate Memcache; writes update MySQL and *delete*—rather than overwrite—the cached key to make invalidations idempotent). Key mechanisms:
  - **Leases:** A 64-bit token issued on cache miss prevents both *thundering herds* (rate-limiting concurrent misses for a hot key) and *stale sets* (invalidating a lease if a concurrent `delete` arrives before `set`).
  - **Gutter:** Small standby pool taking over briefly when a Memcache server fails, absorbing misses without hammering MySQL (with short TTLs instead of invalidation fan-out).
  - **Regional pools & McSqueal:** Batch invalidations tailed from MySQL replication logs (`mcsqueal`) across frontend clusters; remote regions write to the primary region's DB and set a short-lived *remote marker* to steer reads away from stale lagging replicas.
  - **Cold cluster warmup:** New clusters check a warm sibling cluster on miss before hitting MySQL, using a brief *hold-off* period after deletes to avoid repopulating stale values.
- **Trade-offs & limits:** Sacrifices strict linearizability across clusters in favor of extreme throughput, low latency, and operational resilience against cascading DB failures. Adds significant subtle invariants (like delete-vs-set races) precisely because cache and DB are separate systems.
- **Lab connection:** Great contrast to KVRaft's single-source-of-truth design: shows all the real-world anomalies that appear once you relax linearizability for scale.

## 13. Practical Byzantine Fault Tolerance — PBFT (Castro & Liskov, OSDI 1999)

- **Problem:** Provide state-machine replication that tolerates up to `f` *Byzantine* (arbitrary, buggy, or malicious) replicas—including equivocating leaders—in a weakly synchronous network, with practical latency.
- **Core mechanism:** Requires `3f + 1` total replicas so that any two quorums of size `2f + 1` intersect in at least `f + 1` replicas, guaranteeing at least one *honest* replica in the intersection (and ensuring progress even if `f` replicas are silent). Runs a three-phase normal-case protocol (`pre-prepare`, `prepare`, `commit`) using cryptographic MACs/signatures: `prepare` establishes a total order within a view (preventing a malicious primary from equivocating), and `commit` ensures the order survives across *view changes* when replicas suspect a faulty primary and rotate to the next view. Uses periodic checkpoints to garbage-collect logs.
- **Trade-offs & limits:** Tolerates arbitrary failures instead of just crashes, and keeps safety even during unbounded asynchrony (needing eventual synchrony only for liveness). Costs an extra `f` replicas over Raft/Paxos (`3f + 1` vs. `2f + 1`), `O(n²)` all-to-all message complexity per request, and cryptographic overhead—limiting classic PBFT to small replica sets.
- **Lab connection:** Clarifies *why* Raft only needs `2f + 1` (crash-recovery, not Byzantine) and only two logical message phases (no `commit` broadcast round needed because an honest leader cannot equivocate within a term).

---

## Cross-Paper Themes

| System / Paper | Fault Model | Consistency | Primary Bottleneck Mitigation |
| --- | --- | --- | --- |
| MapReduce | Crash-stop workers (re-exec) | Deterministic batch output | Parallel `M`/`R` sharding; local intermediate files; backup tasks |
| GFS | Crash-recovery | Relaxed (at-least-once append) | Master off data path; 64 MB chunks; pipelined writes |
| Paxos / Raft | Crash-recovery (`2f + 1`) | Linearizable (replicated log) | Stable leader (1 RTT steady state); snapshots |
| ZooKeeper | Crash-recovery (`2f + 1`) | Linearizable writes; FIFO client reads | Local follower reads; watches replace polling |
| Spanner | Crash-recovery (Paxos groups) | External consistency (linearizable + serializable) | Sharding across tablets; lock-free snapshot reads via TrueTime |
| Chain Replication / CRAQ | Fail-stop (external master) | Linearizable (CRAQ adds eventual option) | Head/tail split; CRAQ reads clean versions from any node |
| Frangipani | Crash-recovery (trusted nodes) | Coherent shared filesystem | No central file server; shared Petal disk + distributed locks |
| Amazon Aurora | Crash-recovery (`6` copies, `V_w=4, V_r=3`) | Strongly consistent primary; async replicas | Ship redo logs only; materialize pages in storage tier |
| Memcache (Facebook) | Crash-stop cache + DB | Eventual / best-effort (with lease guards) | In-memory look-aside cache; leases; gutter; regional pools |
| PBFT | Byzantine (`3f + 1`) | Linearizable | MACs (not public-key) in normal case; batching; checkpoints |

## Related Guides

- [Raft Invariants Checklist](raft-invariants.md) — detailed rules from Raft Figure 2, Figure 8, and §7.
- [Lab Architecture Notes](lab-architecture-notes.md) — how these ideas map onto Labs 1–5.
- [Debugging Checklist](debugging-checklist.md) — diagnosing lab failures and formatting traces with `cmd/raftlog`.
