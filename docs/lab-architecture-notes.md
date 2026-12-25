# Lab Architecture Notes (Solution-Free)

High-level component boundaries, data flows, state ownership, and concurrency models across the **MIT 6.5840** 5-lab sequence (with cross-references to **Spring 2017 6.824**). Use these notes to sketch clean module boundaries before writing code.

No lab solutions or starter-file snippets appear in this guide.

## 1. MapReduce (`6.5840` Lab 1 / `6.824` Lab 1)

A single coordinator manages job metadata; stateless workers pull tasks over RPC.

```text
+-------------+   RequestTask / ReportDone    +-----------+
| Coordinator | <---------------------------> | Worker 0  | --> temp -> rename -> mr-X-Y / mr-out-Y
| (task table |                               +-----------+
|  + phase)   | <---------------------------> | Worker k  |
+-------------+                               +-----------+
```

- **State ownership:** The coordinator owns the entire mutable task state (guarded by one mutex or a single coordinator goroutine): current phase (`Map`, `Reduce`, `Done`) and each task's state (`Idle`, `InProgress`, `Completed`) plus its start timestamp and/or attempt ID. Workers hold no cross-task durable state.
- **Phase barrier:** No reduce task is handed out until *all* `M` map tasks reach `Completed`. When a worker asks for work while remaining map tasks are `InProgress`, reply with a `Wait` instruction (so the worker stays alive in case another worker crashes) rather than exiting.
- **Crash recovery & stragglers:** Track a deadline (e.g., 10 seconds) for every `InProgress` task. Either a background scanner or the `RequestTask` handler itself re-queues expired tasks to `Idle`. Ignore late `ReportDone` RPCs for tasks already `Completed` (or matching an older attempt ID).
- **Atomic outputs:** Workers write intermediate (`mr-X-Y`) and final (`mr-out-Y`) outputs to temporary files in the same directory and atomically rename them only after closing cleanly. Even if two workers race to finish the same task, observers never see a truncated or half-merged file.
- **Shutdown:** Once all `R` reduce tasks finish, flip the phase to `Done`, return `Exit` to polling workers, and let `Done()` return `true`. Workers also exit cleanly if the coordinator's RPC socket closes.

## 2. Single-Machine Key/Value Server (`6.5840` Lab 2)

*(Not part of Spring 2017 `6.824`.)* Introduces at-most-once semantics and optimistic concurrency over a lossy, reordering, duplicating network before introducing replication.

```text
+-------+   Get(k) / Put(k, v, ver)   +-----------+
| Clerk | -------- (unreliable) ----> | KV Server |  map[key] -> (value, version)
+-------+                             +-----------+
```

- **Versioned optimistic concurrency:** Instead of maintaining an unbounded per-client duplicate table, the server stores `(value, version)` per key. `Put(key, value, version)` succeeds only when the stored version matches `version` (incrementing it by 1); otherwise it returns `ErrVersion` (or `ErrNoKey` for missing keys).
- **Handling `ErrVersion` vs. `ErrMaybe` on retries:**
  - `ErrVersion` on the **first** RPC attempt proves the `Put` never took effect (another client already changed the version or the key is missing).
  - `ErrVersion` on a **retry** is ambiguous: either the first attempt succeeded and its reply was dropped (so the server's version is now `version + 1`), or a concurrent client raced ahead. Return `ErrMaybe` to the caller rather than claiming definite success or failure.
- **Distributed lock built on top:** Each lock client picks a unique owner ID and represents a lock as a KV key (empty string when unlocked, owner ID when held):
  - **Acquire:** `Get(lockKey)`. If empty, call `Put(lockKey, ownerID, ver)`. If it returns `OK`, the lock is acquired. If it returns `ErrMaybe`, re-read with `Get` to check whether `lockKey` now holds `ownerID`. Otherwise retry after a brief backoff.
  - **Release:** `Get(lockKey)` (or reuse the version from acquire). Verify it holds `ownerID`, then conditionally `Put(lockKey, "", ver)`. Treat `ErrMaybe` as checking whether the key is no longer held by `ownerID`.

## 3. Raft (`6.5840` Lab 3A–3D / `6.824` Lab 2A–2C)

A Raft peer wraps mutex-protected consensus state with incoming RPC handlers and a small set of decoupled background goroutines.

```text
                Service / Test Harness
                  |  ^              ^
   Start/Snapshot |  | GetState     | applyCh (single sender, unlocked!)
                  v  |              |
             +---------------------------+
             |      Raft Instance        |
             |  +---------------------+  |     +-----------+
             |  | State (rf.mu)       |------->| Persister | (atomic state + snapshot)
             |  | - persistent        |  |     +-----------+
             |  | - volatile          |  |
             |  | - leader tracking   |  |
             |  +---------------------+  |
             +---------------------------+
               ^          |          ^
    RPC in     |          | RPC out  | timers / signals
    (handlers) |          v (async)  |
         [RequestVote / AppendEntries / InstallSnapshot]
```

- **State split:**
  - *Persistent:* `currentTerm`, `votedFor`, `log[]` (with a sentinel entry at offset 0 holding `lastIncludedTerm`), `lastIncludedIndex`, `lastIncludedTerm`, and snapshot bytes stored atomically via the persister.
  - *Volatile (all servers):* `role` (follower/candidate/leader), `commitIndex`, `lastApplied`, and election-timeout deadline.
  - *Volatile (leader only):* `nextIndex[]` and `matchIndex[]`, reinitialized on every election victory.
- **Goroutine boundaries:**
  1. **RPC handlers (`RequestVote`, `AppendEntries`, `InstallSnapshot`):** Acquire `rf.mu`, run Figure 2 rules, persist if persistent state changed, signal the applier if `commitIndex` or a pending snapshot advanced, release `rf.mu`, and return. Never issue nested RPCs or send on `applyCh` inside a handler.
  2. **Election ticker:** Periodically checks (with short sleep jitter or a resettable `time.Timer`) whether a follower/candidate passed its randomized election deadline. Transitions to candidate, persists, and spawns one short-lived goroutine per peer to send `RequestVote` without holding `rf.mu`.
  3. **Heartbeat / replicator:** While leader, broadcasts `AppendEntries` (or `InstallSnapshot` when `nextIndex[i] <= lastIncludedIndex`) on a fixed heartbeat cadence (`>= 100 ms`) and immediately when `Start()` appends a new command. Each peer's RPC runs concurrently without holding `rf.mu` so one slow or partitioned peer never stalls the quorum.
  4. **Single applier goroutine:** Wakes on a `sync.Cond` when `commitIndex > lastApplied` or a new `InstallSnapshot` awaits delivery. Copies the next message(s) out under `rf.mu`, releases `rf.mu`, sends on `applyCh`, and loops. Centralizing all sends in one goroutine prevents snapshot vs. log-entry reordering.
- **Clean shutdown:** `Kill()` sets an atomic `dead` flag and calls `Broadcast()` on the applier's condition variable so all background goroutines exit promptly.

For the detailed safety rules inside each component, see [Raft Invariants Checklist](raft-invariants.md).

## 4. Fault-Tolerant Key/Value Service (`6.5840` Lab 4A–4C / `6.824` Lab 3A–3B)

Layers a linearizable state machine on top of Raft (and, in `6.5840` Lab 4A, factors the submission/wait/snapshot plumbing into a reusable **RSM** package).

```text
+-------+  RPC (clientId, seqNum)  +-------------------+     Start()     +------+
| Clerk | -----------------------> | KV / RSM Handler  | --------------> | Raft |
| (hint)|                          | (waits on index)  |                 +------+
+-------+                          +-------------------+                    |
                                             ^                              | applyCh
                                             | notify                       v
                                   +-------------------+     Snapshot()  +------+
                                   |  Applier Loop     | --------------> | Raft |
                                   | - dedup table     |                 +------+
                                   | - KV map          |
                                   +-------------------+
```

- **Clerk responsibilities:**
  - Generate a globally unique `clientId` and a monotonically increasing `seqNum` (one in-flight RPC at a time per clerk).
  - Cache the last known leader index to avoid scanning on every call; rotate to the next server on `ErrWrongLeader` or RPC timeout.
  - Keep the *same* `seqNum` across retries of a single client operation so the server can deduplicate it.
- **Server request lifecycle:**
  1. Receive RPC; propose the operation `(opType, key, value, clientId, seqNum)` via `rf.Start()` (or `rsm.Submit()`). If not leader, immediately return `ErrWrongLeader`.
  2. Register a buffered (size 1) notification channel keyed by the returned log index (or by a unique `(index, term)` / operation ID), *then* release `kv.mu` and wait.
  3. Wait until either: (a) the applier delivers a result on the channel, (b) the Raft term changes / leadership is lost (checked via periodic wakeup or notification), or (c) `Kill()` is called. Always remove the channel entry on exit.
  4. Verify that the applied result matches the *exact* `(clientId, seqNum)` submitted (a leadership change can commit a different client's command at the same log index). If it does not match, return `ErrWrongLeader` so the clerk retries.
- **Applier responsibilities (single writer to KV state):**
  - Read `ApplyMsg` sequentially from `applyCh`.
  - If `SnapshotValid`: replace both the KV map and the duplicate-detection table from the snapshot bytes (ignoring snapshots older than `lastApplied`).
  - If `CommandValid`: check the duplicate table (`lastAppliedSeq[clientId]`). Only apply mutating operations when `seqNum > lastAppliedSeq[clientId]`, then record `(seqNum, reply)`. (For `Get`, read the current map value or return the cached reply—because `Get` runs through Raft, it is strictly linearizable.)
  - If a handler is waiting at this index, send the applied reply non-blockingly on its buffered channel.
  - If `maxraftstate != -1` and `persister.RaftStateSize() >= maxraftstate` (or a conservative watermark just below it), serialize `(kvMap, dedupTable)` and call `rf.Snapshot(msg.CommandIndex, bytes)`.
- **Value of the 6.5840 Lab 4A RSM boundary:** Extracting `Submit(req) -> (Err, result)` plus a `StateMachine` interface (`DoOp`, `Snapshot`, `Restore`) isolates all wait-channel, term-change wakeup, and snapshot-threshold logic so both the KV service (4B/4C) and ShardKV (Lab 5) stay focused on application state.

## 5. Sharded Key/Value Service (`6.5840` Lab 5A–5D / `6.824` Lab 4A–4B)

Scales storage and throughput horizontally by partitioning the key space into a fixed set of shards (e.g., 10 or 12) assigned across independent Raft replica groups.

```text
                       +----------------------------+
                       |   Config Controller        |
                       |   (ShardCtrler / ShardCfg) |
                       |   (replicated Raft group)  |
                       +----------------------------+
                          ^                      ^
              query/join  |                      | poll or drive migration
                          |                      |
  +-------+       +---------------+      +---------------+
  | Clerk | ----> | Group GID=100 | <--> | Group GID=101 |
  | k->sh |       | (Raft cluster)| xfer | (Raft cluster)|
  +-------+       | shards {0..4} |      | shards {5..9} |
                  +---------------+      +---------------+
```

### Curriculum Difference (`6.824` vs. Current `6.5840`)

- **Classic model (`6.824` Lab 4 and `6.5840` through 2024):** A Raft-replicated `ShardMaster` / `ShardCtrler` stores an immutable sequence of numbered configurations (`Num`, `Shards -> GID`, `Groups: GID -> []servers`) updated via `Join`, `Leave`, `Move`, and `Query`, using deterministic, minimal-movement rebalancing. Each `ShardKV` group independently polls for `curConfig.Num + 1`, pulls newly assigned shards from previous owners, and requests deletion once installed.
- **Controller-driven model (current `6.5840` Lab 5):** The shard controller explicitly orchestrates reconfiguration via shard-management RPCs (such as freezing a shard at the source group, installing it at the destination group, deleting it at the source, and committing the new configuration), with Lab 5B adding controller crash recovery (re-applying an in-flight migration stored in a fault-tolerant KV service) and Lab 5C handling concurrent controllers via fencing/epochs.

### Key Architectural Invariants (Apply Across Both Models)

- **Monotonic epoch / configuration numbers:** Never skip ahead over intermediate configurations (in the pull model, apply `N -> N+1 -> N+2` strictly one step at a time). In the controller-driven model, persist the next target configuration before moving shards and fence RPCs with the configuration number so a stale/crashed controller cannot overwrite a newer configuration.
- **Per-shard ownership state machine:** Track ownership per shard rather than one global "reconfiguring" lock so unaffected shards keep serving during a partition (`TestChallenge2Unaffected`):
  - `Serving` — owned and ready to execute client RPCs.
  - `Pulling` — newly assigned; waiting for data from the previous owner (reject client RPCs with `ErrWrongGroup`).
  - `Frozen` / `BePulling` — previously owned; frozen while the new owner fetches it (reject client RPCs with `ErrWrongGroup`).
  - `GCing` — installed locally; waiting to confirm the previous owner has deleted its copy (optional state; shard can already serve while GC completes).
  - `NotOwned` — belongs to another group (reject with `ErrWrongGroup`).
- **Commit all state transitions through Raft:** Every configuration change, shard installation, shard freeze, and shard deletion must pass through the local group's Raft log (so all replicas inside a GID stay identical), not just mutate the leader's local memory.
- **Never block the Raft applier on cross-group RPCs:** Run config polling, shard fetching, and shard deletion in dedicated background goroutines (active only on the group's leader) that exchange RPCs unlocked and submit resulting state transitions back into `rf.Start()` / `rsm.Submit()`.
- **Deep-copy KV data *and* duplicate table together:** Transferring a shard without the corresponding client `(clientId -> lastSeq, lastReply)` entries allows a retried client write to execute twice on the new group. Always merge incoming duplicate tables by keeping the *higher* `seqNum` per client, and deep-copy all maps before encoding.
- **Garbage-collect and snapshot migrated-out shards (`TestChallenge1Delete`):** Once a shard is durably installed on its destination group, delete the shard's keys from the source group (via a Raft-committed delete command), drop obsolete transfer payloads, and include shard maps, duplicate tables, and config metadata in snapshots so persisted Raft state actually shrinks.

## 6. Recurring Principles Across All Five Labs

1. **Single-writer serialization.** Mutate core state from one place (coordinator mutex, Raft `rf.mu`, KV applier loop, ShardKV applier loop) so invariants are checked atomically.
2. **Explicit monotonic epochs.** Use terms (Raft), attempt IDs (MapReduce), versions (Lab 2), sequence numbers (KVRaft), and config numbers (ShardKV) to reject stale or reordered messages safely.
3. **Never hold locks across I/O.** RPCs, disk/network waits, and `applyCh` sends must run unlocked; copy slices/maps out before releasing the lock and re-verify epochs after re-acquiring it.
4. **Idempotency everywhere.** Retries are inevitable under unreliable networks. Design RPCs, state transitions, and file renames so duplicates are safe no-ops.
5. **Atomic durability boundaries.** Persist consensus metadata alongside compacted snapshots, and include deduplication and shard-ownership state inside every service snapshot.

## Related Guides

- [Raft Invariants Checklist](raft-invariants.md) — exact consensus rules behind Lab 3.
- [Debugging Checklist](debugging-checklist.md) — triage matrix, `-race` tips, and `cmd/raftlog` usage.
- [Core Paper Reading Notes](paper-notes.md) — original system papers motivating each lab.
