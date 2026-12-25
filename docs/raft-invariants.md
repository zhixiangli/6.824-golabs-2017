# Raft Invariants Checklist

A solution-free checklist of Raft safety, liveness, persistence, and log-compaction invariants, anchored to the extended Raft paper (*In Search of an Understandable Consensus Algorithm*, Ongaro and Ousterhout, 2014). Use this alongside Figure 2 and Section 5 of the paper when auditing an implementation for **MIT 6.5840 (Lab 3A–3D)** or **MIT 6.824 (Lab 2A–2C)**.

No lab code or starter snippets appear in this guide.

## 1. The Five Core Safety Properties (Figure 3)

Every Raft implementation must uphold these five properties under arbitrary message loss, duplication, reordering, partitions, and crash-recovery (non-Byzantine faults):

- **Election Safety (§5.2):** At most one leader can be elected in a given term.
- **Leader Append-Only (§5.3):** A leader never overwrites or deletes entries in its own log; it only appends new entries.
- **Log Matching (§5.3):** If two logs contain an entry with the same index and term, then (a) those entries store the same command, and (b) the logs are identical in all preceding entries through that index.
- **Leader Completeness (§5.4.3):** If a log entry is committed in a given term, that entry will be present in the logs of the leaders for all higher-numbered terms.
- **State Machine Safety (§5.4.3):** If a server has applied a log entry at a given index to its state machine, no other server will ever apply a different log entry for the same index.

## 2. Terms, Roles, and Stale RPCs (Figure 2, Rules for Servers)

- [ ] **`currentTerm` is strictly monotonic.** It starts at `0`, only increases, and never decreases across restarts.
- [ ] **Single vote per term.** `votedFor` is cleared (set to none/null) *only* when `currentTerm` increases. Never clear `votedFor` on a heartbeat, an `AppendEntries` RPC in the same term, or a restart.
- [ ] **Step down on any higher term.** On *any* RPC request or RPC reply where `term > currentTerm`, set `currentTerm = term`, clear `votedFor`, transition to follower, and persist before replying or continuing.
- [ ] **Candidate yields to same-term leader.** If a candidate receives `AppendEntries` with `term >= currentTerm`, it recognizes the sender as leader and transitions to follower (without clearing `votedFor` if `term == currentTerm`).
- [ ] **Discard stale RPC replies.** Because RPCs run without holding the server mutex, re-check both `currentTerm == args.Term` and the expected role (candidate for `RequestVote`, leader for `AppendEntries` / `InstallSnapshot`) after re-acquiring the lock. Ignore the reply if either changed while the RPC was in flight.
- [ ] **Reject stale RPC requests.** Return `false` immediately from `RequestVote` and `AppendEntries` when `args.Term < currentTerm` (and ignore `InstallSnapshot` when `args.Term < currentTerm`).
- [ ] **No side effects across concurrent votes.** Tally `RequestVote` replies only while still a candidate in the exact term of the election. Promote to leader at most once per term (on the transition from `< majority` to `>= majority`, not on every subsequent vote).

## 3. Elections and Log Up-to-Date Restriction (§5.2, §5.4.1)

- [ ] **Lexicographic up-to-date check (§5.4.1).** Grant a vote only if `votedFor` is none or equals `candidateId`, *and* the candidate's log is at least as up-to-date as the receiver's:
  1. Higher `lastLogTerm` wins, regardless of log length.
  2. If `lastLogTerm` values are equal, `candidate.lastLogIndex >= receiver.lastLogIndex` wins.
- [ ] **Reset the election timer only on the three valid events (Figure 2):**
  1. Receiving `AppendEntries` from the current leader (`args.Term >= currentTerm`, even if the log consistency check returns `false`).
  2. Granting a vote to a candidate.
  3. Starting a new election (incrementing `currentTerm`, voting for self, broadcasting `RequestVote`).
  - Do *not* reset the timer when rejecting `AppendEntries` with a stale term, when denying a vote, or merely when stepping down on a higher-term `RequestVote` whose candidate has a stale log (resetting on a rejected `RequestVote` lets a partitioned peer with an outdated log continuously starve a healthy leader/candidate in an election).
- [ ] **Check `currentTerm` update without timer reset carefully.** When receiving `RequestVote` with `args.Term > currentTerm`, step down to follower and clear `votedFor` first, then run the up-to-date check. Only reset the election timer if you actually grant the vote.
- [ ] **Randomized timeouts.** Choose an election timeout window meaningfully larger than the heartbeat interval (the MIT harness limits leaders to at most 10 heartbeats/second, so `>= 100 ms` between heartbeats) and wide enough that concurrent timeouts separate quickly (for example, `300–600 ms`).

## 4. Log Replication and Truncation (§5.3, Figure 2)

- [ ] **Consistency check at `prevLogIndex` (Receiver rule 2).** Reply `false` if the follower's log does not contain an entry at `prevLogIndex` whose term matches `prevLogTerm`.
- [ ] **Never truncate a matching prefix (Receiver rule 3).** Iterate over `args.Entries` and delete the existing entry and everything after it *only* when an existing entry conflicts (same index, different term). If a delayed or reordered `AppendEntries` contains a shorter prefix of entries that already match the follower's log, leave the follower's longer suffix intact.
- [ ] **Append only missing entries (Receiver rule 4).** Append any entries from `args.Entries` not already in the log after checking for conflicts.
- [ ] **Conservative follower `commitIndex` update (Receiver rule 5).** If `args.LeaderCommit > commitIndex`, set `commitIndex = min(args.LeaderCommit, index of last new entry)` — i.e., `min(args.LeaderCommit, args.PrevLogIndex + len(args.Entries))`. Do *not* clamp to the follower's full `lastLogIndex`, because trailing entries past this RPC may be uncommitted entries from an older term that a future RPC will overwrite.
- [ ] **Compute `nextIndex` and `matchIndex` from the request, not the leader's current log.** On a successful `AppendEntries` reply, derive the new matched index from `args.PrevLogIndex + len(args.Entries)`, not `leader.lastLogIndex` (new entries may have been appended while the RPC was in flight). Keep `matchIndex[i]` monotonically non-decreasing (`matchIndex[i] = max(matchIndex[i], newMatch)`) and set `nextIndex[i] = matchIndex[i] + 1` so an out-of-order reply to an earlier RPC cannot regress `matchIndex[i]`.
- [ ] **Accelerated log backup (§5.3).** On rejection, decrementing `nextIndex[i]` by 1 per round-trip is too slow for long divergent logs (`TestBackup2B` / `TestBackup3B`). Return conflict hints (such as `XTerm`, `XIndex`, and `XLen`) so the leader skips an entire conflicting term or jumps straight to the follower's log end in one round-trip. Always verify `nextIndex[i]` stays `>= 1` (and switch to `InstallSnapshot` when `nextIndex[i] <= lastIncludedIndex`).
- [ ] **Initialize leader tracking arrays on election.** On becoming leader, set `nextIndex[i] = lastLogIndex + 1` and `matchIndex[i] = 0` for all peers (and track the leader's own match as `lastLogIndex`).

## 5. The Figure 8 Commit Rule (§5.4.2)

- [ ] **Commit only current-term entries by counting replicas.** A leader may advance `commitIndex` to `N` *only* when all three conditions hold:
  1. `N > commitIndex`
  2. A majority of servers (including the leader itself) have `matchIndex[i] >= N`
  3. `log[N].term == currentTerm`
- [ ] **Earlier-term entries commit indirectly.** Once an entry from `currentTerm` at index `N` is committed, Log Matching guarantees every preceding entry (`< N`), including entries from older terms, is also committed.

```text
Term 2 entry at index 2 is replicated on S1, S2, S3 (majority of 5),
yet if S1 (leader in Term 4) commits index 2 directly by counting replicas,
S5 (which has a Term 3 entry at index 2) can still win Term 5 from S2, S3, S4, S5
because S5's lastLogTerm (3) >= S2/S3 (2) and S4 (1) — overwriting index 2!

  S1: [T1] [T2]        (leader in T4, never appended a T4 entry)
  S2: [T1] [T2]
  S3: [T1] [T2]
  S4: [T1]
  S5: [T1] [T3]        (eligible to win T5 and erase [T2])
```

- [ ] **Course caveat on no-op entries (§8).** Production Raft papers recommend that a new leader append a blank no-op entry in its `currentTerm` immediately after winning an election so prior-term entries commit quickly without waiting for a client command. In MIT `6.824` / `6.5840`, do *not* append an unrequested no-op entry inside Raft if the test suite asserts exact log indices (such as `TestBasicAgree` / `TestConcurrentStarts`).

## 6. Persistence and Crash Recovery (§5.2, Figure 2)

- [ ] **Persist exactly the required state.** `currentTerm`, `votedFor`, and `log[]` (plus snapshot metadata `lastIncludedIndex` and `lastIncludedTerm`, and the snapshot bytes once compaction is active) must be saved to durable storage.
- [ ] **Persist *before* externalizing a change.** Save state before replying to an RPC (`RequestVote`, `AppendEntries`, `InstallSnapshot`), before sending a `RequestVote` after incrementing `currentTerm` or setting `votedFor`, and before returning from `Start()` or broadcasting newly appended entries. (Persist once per batch mutation, not inside a tight per-entry loop.)
- [ ] **Do not persist volatile state.** `commitIndex`, `lastApplied`, `nextIndex[]`, and `matchIndex[]` are volatile. On restart, initialize `commitIndex` and `lastApplied` to `lastIncludedIndex` (`0` when no snapshot exists), and do not emit already-snapshotted entries again.
- [ ] **Persist under the lock and read under the lock.** Serialize Raft state while holding the mutex so a concurrent mutation cannot produce an inconsistent snapshot or reorder two `Save` calls.
- [ ] **Atomic state-plus-snapshot persistence.** Use the persister's combined save operation whenever updating a snapshot so the trimmed log metadata (`lastIncludedIndex`, `lastIncludedTerm`) and the snapshot byte slice can never diverge across a crash.

## 7. Log Compaction and Snapshots (§7, 6.5840 Lab 3D / 6.824 Lab 3B)

- [ ] **Strict separation of logical index and slice offset.** Keep `lastIncludedIndex` and `lastIncludedTerm`, and store a sentinel entry at slice index `0` carrying `lastIncludedTerm`. Every translation obeys:
  - `sliceIndex = logicalIndex - lastIncludedIndex`
  - `logicalIndex = sliceIndex + lastIncludedIndex`
  - `lastLogIndex = lastIncludedIndex + len(log) - 1`
- [ ] **Never snapshot backwards or past committed state.** In `Snapshot(index, data)`, ignore stale calls where `index <= lastIncludedIndex`. Reject or ignore any `index > commitIndex` (or `index > lastApplied`, since the state machine can only snapshot state it has applied).
- [ ] **Release the old slice backing array.** Reslicing `log = log[offset:]` retains the full backing array in memory and leaks compacted entries. Copy the kept sentinel plus suffix into a newly allocated slice.
- [ ] **Deep-copy snapshot slices.** Copy the snapshot byte slice passed in or out so caller/service mutations cannot race with persisted bytes or outgoing `InstallSnapshot` RPCs.
- [ ] **Ignore stale `InstallSnapshot` RPCs.** Return immediately if `args.Term < currentTerm` or `args.LastIncludedIndex <= commitIndex` (the follower has already committed past that snapshot, and a snapshot must never roll `commitIndex` or `lastApplied` backward).
- [ ] **Trim or discard follower log on `InstallSnapshot` (Figure 13, rules 6–7).** If an existing log entry has the same index and term as `args.LastIncludedIndex` and `args.LastIncludedTerm`, retain the log entries following it and discard the prefix. Otherwise, discard the entire log and keep only the sentinel at `(lastIncludedIndex, lastIncludedTerm)`.
- [ ] **Switch leaders to `InstallSnapshot` when behind the compaction point.** Whenever `nextIndex[i] <= lastIncludedIndex` while replicating to peer `i`, send `InstallSnapshot` instead of `AppendEntries`.

## 8. Applying Committed Entries and Concurrency

- [ ] **Strictly monotonic, at-most-once delivery.** Each committed index is delivered on `applyCh` once and in ascending logical order. A delivered snapshot advances the service to `lastIncludedIndex`, and the next command message must be `lastIncludedIndex + 1`.
- [ ] **Never send on `applyCh` while holding `rf.mu`.** The service reading `applyCh` may call back into Raft (`Snapshot()`, `Start()`, `GetState()`), which deadlocks immediately if Raft holds `rf.mu` across the channel send.
- [ ] **Use a single serialized applier goroutine.** Deliver *both* command entries and received snapshots through one applier goroutine (signaled via `sync.Cond` or a non-blocking notification channel). Sending `InstallSnapshot` directly from the RPC handler goroutine races with the applier goroutine and can deliver a snapshot *after* a newer log entry.
- [ ] **Copy data out before unlocking.** When preparing `AppendEntries` RPC arguments or `ApplyMsg` batches, copy slices while holding `rf.mu` so concurrent log truncation or appends cannot trigger a Go data race.
- [ ] **Guard `lastApplied` against snapshot jumps.** After releasing `rf.mu` to send a message or batch on `applyCh`, re-check `lastApplied` and pending snapshot state so a newly arrived `InstallSnapshot` neither gets overwritten by a lower `lastApplied` nor leaves a gap between `lastIncludedIndex` and the next applied entry.
- [ ] **Wake blocked goroutines on `Kill()`.** Set the atomic `dead` flag and broadcast on any `sync.Cond` (and/or close a done channel) so the ticker, replicator, and applier exit cleanly without leaking across tests.

## 9. Quick Cross-Reference: Invariant to Test Failure

| Invariant Violated | Paper Reference | Typical Test Failure (`6.824` / `6.5840`) |
| --- | --- | --- |
| Stale timer reset or wrong election timeout | §5.2 | `TestInitialElection`, `TestReElection`, `TestManyElections` |
| Wrong up-to-date comparison or duplicate vote | §5.2, §5.4.1 | `TestReElection`, `TestFigure8Unreliable2C` / `3C` |
| Truncating matching prefix on delayed RPC | §5.3, Fig. 2 rule 3 | `TestUnreliableAgree`, `TestFigure8Unreliable2C` / `3C` |
| Missing accelerated log backup | §5.3 | `TestBackup2B` / `3B` |
| Excessive RPCs / busy-looping `AppendEntries` | §5.2 | `TestCount2B` / `3B` |
| Committing earlier-term entry directly | §5.4.2, Fig. 8 | `TestFigure82C` / `3C`, `TestFigure8Unreliable2C` / `3C` |
| Missing `persist()` before RPC reply/send | §5.2, Fig. 2 | `TestPersist1`, `TestPersist2`, `TestPersist3` |
| Holding `rf.mu` during `applyCh` send | Implementation | Hang/timeout in `TestSnapshotBasic3D` or KVRaft snapshot tests |
| Snapshot vs. log-entry reordering on `applyCh` | §7 | `TestSnapshotInstallUnreliable3D`, KVRaft linearizability failures |
| Backing-array retention after compaction | §7 | High memory usage / oversized persisted state in snapshot tests |

## Related Guides

- [Debugging Checklist](debugging-checklist.md) — diagnosing hangs, `-race` reports, and log traces with `cmd/raftlog`.
- [Lab Architecture Notes](lab-architecture-notes.md) — state ownership and concurrency boundaries across Labs 1–5.
- [Core Paper Reading Notes](paper-notes.md) — key mechanisms and trade-offs across the course papers.
