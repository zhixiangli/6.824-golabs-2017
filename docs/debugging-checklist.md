# Distributed Systems Debugging Checklist

A practical triage playbook for MIT 6.5840 and 6.824 (Raft, KVRaft, and ShardKV). Start from the fastest signal—capturing a deterministic trace with `-race` and a bounded timeout—before digging into individual RPCs.

No lab solutions or starter code are included in this guide.

## 1. Capture a Reproducible Failure

1. **Always enable `-race` and a bounded `-timeout`.** Go's default test timeout is 10 minutes. Use a shorter timeout so deadlocks dump every goroutine's stack trace promptly:
   ```bash
   GOTRACEBACK=all go test -race -v -run TestFigure8Unreliable3C -timeout 120s
   ```
   *(In Spring 2017 `6.824`, substitute `2A`/`2B`/`2C` test suffixes for `3A`/`3B`/`3C`.)*
2. **Stop on the first failure in a loop.** Most consensus bugs are timing-dependent. Capture failing logs to disk so you can inspect them without re-running:
   ```bash
   for i in $(seq 1 50); do
     echo "=== run $i ==="
     if ! go test -race -run TestFigure8Unreliable3C -timeout 120s > /tmp/raft-fail.log 2>&1; then
       echo "failed on run $i; log saved to /tmp/raft-fail.log"
       break
     fi
   done
   ```
   *(A parallel Go runner, `cmd/stresstest`, is planned as a future follow-up.)*
3. **Compare with and without `-race`.** The race detector slows execution significantly and serializes some memory operations. A test that fails *only* under `-race` with no race warning usually points to overly tight election timeouts, coarse lock contention, or unnecessary busy-waiting.
4. **Minimize the failing test first.** Fix failures in `TestBasicAgree`, `TestRejoin`, and `TestBackup` before hunting failures in `TestFigure8Unreliable` or KVRaft linearizability tests; smaller tests surface the same invariant bug in a tenth of the log volume.

## 2. Format `DPrintf` Logs with `cmd/raftlog`

Plain interleaved `DPrintf` lines are hard to scan when 3–5 servers are exchanging concurrent RPCs. Format your debug lines with a leading timestamp, a short uppercase topic tag, a peer token (`S0`, `S1`, ...), and the current term (`T3`):

```text
000010 VOTE S0 T1 starting election
000012 VOTE S1 T1 granted vote to S0
000015 VOTE S2 T1 granted vote to S0
000016 LEAD S0 T1 won election (3/3)
```

Useful topic conventions: `TIMR` (election/heartbeat ticks), `VOTE`, `TERM`, `LEAD`, `LOG1` (leader replication), `LOG2` (follower append/conflict), `CMIT` (commit index advances), `APPL` (applier deliveries), `SNAP` (snapshots and `InstallSnapshot`), `PERS` (persistence), `DROP` (rejected/stale RPCs), `CLNT` (clerk/client RPCs), and `INFO`/`TEST`.

Then pipe `go test` output or a saved log file through `cmd/raftlog` from this repository:

```bash
# Side-by-side peer columns with timestamp deltas, hiding noisy timer ticks:
raftlog -peers 3 -header -ignore TIMR /tmp/raft-fail.log

# Focus strictly on elections and commits:
raftlog -topics VOTE,TERM,LEAD,CMIT /tmp/raft-fail.log

# Stream live output from go test with Go's standard log.Lmicroseconds timestamps:
go test -race -v -run TestBackup3B 2>&1 | raftlog -peers 5 -col-width 22
```

When reading the formatted timeline:
- **Scan downward in one column** to follow a single server's state transitions and verify its term never drops and it never votes twice in one term.
- **Watch the `DELTA` column** for unexpected jumps (e.g., `+300ms` gaps right before an election) that reveal a stalled heartbeat or a goroutine blocked on a lock or channel.
- **Jump backward from the first `FAIL` or `apply error` line** to the exact index and term where two servers diverged, then re-run `raftlog` filtered to `-topics VOTE,LEAD,LOG1,LOG2,CMIT,SNAP`.

## 3. Symptom-to-Cause Triage Matrix

### Raft Elections (`2A` / `3A`)

| Symptom | Likely Causes |
| --- | --- |
| No leader elected / repeated split votes | Election timeout range too narrow or identical across peers (unseeded/constant timeout); not voting for self; calling `RequestVote` synchronously in a loop so one disconnected peer blocks the rest; missing `currentTerm` increment before requesting votes. |
| Constant leader changes on a healthy network | Heartbeat interval too slow relative to election timeout (keep heartbeats at ~100 ms and election timeout ~300–600 ms); follower not resetting timer on valid `AppendEntries`; leader holding `rf.mu` across a slow RPC or `applyCh` send, delaying heartbeats. |
| Two leaders active in the same term | `votedFor` cleared on same-term RPC or heartbeat; stale `RequestVote` reply counted in a newer term; missing step-down on `term > currentTerm`. |
| Partitioned peer disrupts cluster upon reconnect | Receiver resets election timer when *denying* a `RequestVote` from a peer with a stale log (note: a disconnected peer *will* force a higher term upon reconnect in basic Raft without Pre-Vote, which is normal, but only an up-to-date peer should win the ensuing election). |

### Raft Replication & Persistence (`2B`–`2C` / `3B`–`3C`)

| Symptom | Likely Causes |
| --- | --- |
| `one()` times out / never reaches agreement | `Start()` returns wrong index/term/isLeader; leader only counts `matchIndex` without counting itself; `commitIndex` only checked on non-empty appends rather than every successful reply; applier goroutine not signaled after `commitIndex` advances. |
| `TestBackup` times out | `nextIndex` decrements by 1 per rejection instead of using accelerated conflict-term / log-length hints; `nextIndex` clamped incorrectly below `1`. |
| `TestCount` fails (too many RPCs) | Sending `AppendEntries` on every loop spin or short sleep instead of on the heartbeat timer and new `Start()` calls; re-sending redundant RPCs on stale replies. |
| `apply error: server X committed Y, server Z committed W` | Directly committing an entry from an earlier term (Figure 8 violation); truncating a matching prefix on a delayed/reordered `AppendEntries` (Figure 2 rule 3); updating `matchIndex` from `leader.lastLogIndex` instead of `args.PrevLogIndex + len(args.Entries)`; broken up-to-date check in `RequestVote`. |
| `apply error: out of order` | Sending entries and snapshots to `applyCh` from two different goroutines; updating `lastApplied` across an unlocked window without serializing through one applier; off-by-one when translating logical index to slice index. |
| Lost entries or wrong term after restart | Forgetting `persist()` after changing `currentTerm`, `votedFor`, or `log` (before replying to or sending RPCs); calling `persist()` outside the mutex; ignoring the persisted byte slice in `Make()`. |

### Raft Snapshots (`3D` / `6.824` `3B`)

| Symptom | Likely Causes |
| --- | --- |
| `index out of range` panic | Mixing logical Raft index with slice offset (`sliceIdx = logicalIdx - lastIncludedIndex`); missing sentinel entry at `log[0]` storing `lastIncludedTerm`; not switching from `AppendEntries` to `InstallSnapshot` when `nextIndex[i] <= lastIncludedIndex`. |
| Snapshot test hangs / times out | Holding `rf.mu` while sending `ApplyMsg` on `applyCh` while the service calls `rf.Snapshot()` (which needs `rf.mu`). |
| Persisted Raft state grows past `maxraftstate` | Never triggering a snapshot after applying entries (or after installing a snapshot); checking `maxraftstate == 0` instead of `maxraftstate != -1`; reslicing `log[offset:]` without copying to a fresh backing array; skipping `SaveStateAndSnapshot` atomic save. |
| `InstallSnapshot` wipes newer committed entries | Failing to ignore stale `InstallSnapshot` where `args.LastIncludedIndex <= commitIndex`; failing to retain the suffix when the log already has a matching entry at `(lastIncludedIndex, lastIncludedTerm)`. |

### KVRaft (`6.824` Lab 3 / `6.5840` Lab 4)

| Symptom | Likely Causes |
| --- | --- |
| Duplicate `Put` / `Append` applied twice | Duplicate table missing or not keyed by `(clientId, seqNum)`; checking duplicates only on RPC submission instead of inside the applier when the entry actually commits (two retries can both enter the Raft log before either applies); duplicate table omitted from snapshots. |
| Linearizability violation / stale `Get` | Serving `Get` directly from the local map without routing through Raft (a partitioned old leader still thinks it is leader); returning a cached reply for the *same log index* without checking that the applied `(clientId, seqNum)` matches the waiting RPC. |
| Client RPC hangs forever after leader change | Waiting handler only listens on a per-index channel and never wakes up when the server loses leadership (term changes or `GetState()` says not leader) or when `Kill()` is called. |
| Memory grows in `TestSpeed` / `TestSnapshot` | Storing every historical `seqNum` per client instead of only the latest `seqNum` and result (each clerk issues one request at a time); never deleting completed wait channels from the pending-request map. |

### ShardKV (`6.824` Lab 4 / `6.5840` Lab 5)

| Symptom | Likely Causes |
| --- | --- |
| Lost keys or `ErrWrongGroup` during reconfiguration | Skipping directly from config `N` to `N+2` instead of advancing one config at a time; serving client RPCs for a shard that is still `Pulling` or already frozen for transfer; not returning `ErrWrongGroup` when the applied shard state differs from submission time. |
| Duplicate client writes after shard moves | Failing to copy and transfer the client duplicate-detection table alongside the shard's key-value map (or aliasing the live map during transfer/serialization, causing races or cross-shard corruption). |
| `TestChallenge1Delete` fails (state too large) | Leaving migrated-out shards in the server's map after handoff; holding old shard payloads inside snapshots or Raft logs; not triggering a new snapshot after deleting a migrated-out shard. |
| `TestChallenge2Unaffected` hangs | Blocking all shards (or the Raft applier) while waiting to fetch a single shard from an unreachable group; holding a global lock during inter-group RPCs. |

## 4. Reading `go test -race` Reports

A race report shows two goroutines accessing the same memory address concurrently, with at least one write:

- Look at the **top stack** (`Write at ...` or `Read at ...`) and the **second stack** (`Previous write at ...` or `Previous read at ...`), then check the exact line inside your package (skip `runtime/` and `sync/` frames).
- Common hidden races in Go distributed-systems labs:
  1. **Aliased slice in RPC args or `ApplyMsg`.** Copying a slice header under `rf.mu` and passing it into an outgoing RPC struct lets a concurrent log truncation mutate the same backing array while `labgob` encodes the RPC. Allocate a fresh copy with `append([]Entry(nil), slice...)` before unlocking.
  2. **Aliased maps in snapshots or shard transfers.** Go maps are reference headers. Deep-copy both KV maps and duplicate tables before sending them across RPCs or releasing locks.
  3. **Logging outside the lock.** Reading `rf.currentTerm`, `rf.state`, or `len(rf.log)` in a `DPrintf` call after `rf.mu.Unlock()` is a real data race.
  4. **Un-synchronized `dead` flag.** Write with `atomic.StoreInt32` in `Kill()` and read with `atomic.LoadInt32` in `killed()`.
  5. **Loop-variable capture (older Go versions).** In Go 1.22+, `for` loop variables are per-iteration, so this is less common, but still pass explicit values into goroutines when reading mutable struct fields like `nextIndex[peer]`.

## 5. Reading Deadlock Stack Dumps

When a test hits `-timeout`, Go prints every goroutine's stack and wait reason (`[semacquire]`, `[chan send]`, `[chan receive]`, `[sync.Cond.Wait]`, `[select]`).

1. **Skip `testing.tRunner` and `time.Sleep` first** unless you are looking for a livelock.
2. **Count goroutines stuck in `sync.(*Mutex).Lock` (`[semacquire]`).** Find the single goroutine that already holds the mutex and see what *it* is waiting on.
3. **Check for the classic Raft/KV two-goroutine cycle:**
   - Goroutine A (Raft applier): holds `rf.mu`, blocked at `[chan send]` on `applyCh`.
   - Goroutine B (KV applier): reading `applyCh`, currently inside `rf.Snapshot()`, blocked at `[semacquire]` on `rf.mu`.
   - *Fix:* never send on `applyCh` while holding `rf.mu`.
4. **Check lock-order inversion between `kv.mu` and `rf.mu`.** Maintain one strict lock order everywhere (and avoid holding `kv.mu` across blocking calls such as waiting on a reply channel or doing RPCs).
5. **Check unbuffered reply channels.** If a KV RPC handler times out and stops reading its reply channel, the applier goroutine will block forever on `ch <- reply` unless the channel has buffer size `1` (or uses a non-blocking `select` / `sync.Cond`).
6. **Check `sync.Cond.Wait` after `Kill()`.** If goroutines remain parked at `[sync.Cond.Wait]` after a server is killed, ensure `Kill()` acquires the condition's locker (or sets the atomic flag before calling `Broadcast()`) and every `Wait()` loop checks `killed()`.

## 6. Performance and Timing Hygiene

- **Respect the heartbeat budget.** The course test suite enforces at most 10 heartbeats per second per leader (`>= 100 ms` interval).
- **Avoid busy-waiting.** Replace 1 ms polling loops in the applier and RPC wait paths with `sync.Cond` or buffered channels. Busy loops waste CPU across the dozens of goroutines the test harness spawns in one process, starving timers under `-race`.
- **Batch `persist()` calls.** When appending a slice of entries from `AppendEntries`, call `persist()` once after the loop, not once per entry.
- **Avoid unnecessary replication work.** Trigger immediate `AppendEntries` when `Start()` appends a command, rather than waiting up to 100 ms for the next heartbeat; this keeps `TestSpeed` and KVRaft throughput well within limits without inflating idle RPC counts.
- **Clean up goroutines on `Kill()`.** Because `go test` runs all subtests inside a single process, leaked tickers and appliers from earlier tests slowly accumulate CPU and memory overhead.

## Related Guides

- [Raft Invariants Checklist](raft-invariants.md) — line-by-line check of Figure 2, Figure 8, and snapshot rules.
- [Lab Architecture Notes](lab-architecture-notes.md) — component boundaries and goroutine design for Labs 1–5.
- [Core Paper Reading Notes](paper-notes.md) — background on Raft, linearizability, and replication papers.
