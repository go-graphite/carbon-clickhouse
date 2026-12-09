# Review follow-ups — design

Date: 2026-12-09
Status: draft for review

## Intent

Four independent follow-ups found in the review of the spool-backpressure and
toolchain work (branch `followups`, base `1b1540f`). Each is a small, closed
change with its own test; none depends on another.

1. Replace `github.com/pierrec/lz4` v2 with `github.com/pierrec/lz4/v4`.
2. Replace the 100 ms gate polling in the receivers with the race-free
   `Changed()`-before-`Accepting()` wait pattern.
3. Stop re-counting/re-reporting write errors on a chunk that is already
   broken.
4. Stop double-counting the in-progress chunk in the spool budget.

Non-goals: protobuf regeneration, behaviour changes beyond the four items,
commits on `master`, any change to the spool layout or config keys.

## 1. lz4 v2 → v4

### Current code (as of 1b1540f)

- `writer/writer.go`: `lz4.Header{BlockMaxSize: 4 << 20, CompressionLevel: compLevel}`
  set on `lz4.NewWriter(out)` per chunk; `lz4.Extension` for the file name.
- `helper/RowBinary/reader.go`: `lz4.NewReader(fd)` for `*.lz4` files,
  `lz4.Extension` for the suffix check.
- `uploader/write_test.go`: `writeFile()` builds a v2 writer the same way.
- go.mod: `github.com/pierrec/lz4 v2.6.1+incompatible`.

v2 is unmaintained; v4 is the supported line. Verified against the fetched
module `github.com/pierrec/lz4/v4@v4.1.35` (source read in the module cache):
v4 reads and writes the same LZ4 frame format v2 wrote, so no on-disk
migration is needed.

### Defect and compatibility requirement

An in-place upgrade with a non-empty spool must keep working: spool chunks
written by the **old v2 writer** must still be uploaded, i.e. read by the new
v4 reader. Files written by the new v4 writer need not be readable by an old
binary (upgrade is one-way). Both writers emit standard LZ4 frames, so the
v4 reader reads v2 output; but this must be proven with a test, not assumed.

### Design

- Module: `github.com/pierrec/lz4/v4 v4.1.35` (latest at time of writing),
  vendored (`go mod tidy && go mod vendor`), v2 dropped from go.mod/vendor.
- Fixture first: a `//go:build ignore` generator under
  `helper/RowBinary/testdata/` writes a small `.lz4` RowBinary fixture with
  the **v2** writer (exactly the old default header: 4 MiB blocks, level 0)
  while go.mod still has v2. The fixture and the generator are committed;
  only afterwards is the import swapped. A test reads the committed fixture
  with the v4-based reader and asserts the exact records.
- Writer: v4 has no `Header` struct; options go through
  `Writer.Apply(...Option)` after `NewWriter(out)` (legal in the `newState`
  the constructor leaves). Replace the `lz4Header` field with a prebuilt
  `[]lz4.Option`. v4 defaults are `Block4Mb` + **checksum on**; the plan keeps
  v2's byte shape explicitly: `BlockSizeOption(Block4Mb)`,
  `CompressionLevelOption(level)`, and NO `ChecksumOption` — v4's default
  content checksum ON matches v2, which wrote a content checksum
  (`Header.NoChecksum == false`). *(reviewer amendment: integrity of spool files
  matters after disk-full truncations)*.
- `lz4.Extension` does not exist in v4 → single source of truth
  `RowBinary.Lz4Extension = ".lz4"`, used by the reader and the writer.
- `compWriter` interface (`Write/Flush/Close`) is unchanged; `*lz4.Writer`
  (v4) satisfies it.

### Compression-level mapping (exact)

Config `[data] compression-level` (int, documented contract: 0 = normal LZ4,
≥1 = HC with that depth; v2 accepted any int, 0 = fast block compressor,
≠0 = `CompressBlockHC(depth)`).

| config value | v4 `lz4.CompressionLevel` |
|---|---|
| `0` | `lz4.Fast` |
| `1` … `9` | `lz4.Level1` … `lz4.Level9` (1:1) |
| `> 9` | `lz4.Level9` (clamped) |
| `< 0` | `lz4.Fast` (clamped) |

Clamping (not rejecting) at writer construction, with a Warn log: an existing
installation with an out-of-contract value must still start after upgrading;
rejecting at config time would need a new validation pass and a harder
startup failure with no benefit the log line does not already provide.
*(my call: clamp. The mapped level loses v2's exact HC depth semantics —
v4 `Level1..9` is a different HC implementation — but the output is a valid
LZ4 frame either way and the "higher = better" contract is preserved.)*

## 2. Receiver gate without polling

### Current code

`receiver/admission.go` re-checks the gate every `gateCheckInterval = 100 ms`:
`serveGated` sets an Accept deadline, `waitGate` adds a safety timer, and
`udp.go` re-checks with a read deadline each round. Every 100 ms the process
wakes up even when nothing happens — CPU burn while paused, which the
backpressure design explicitly forbade.

### Design — race-free pattern

Ordering invariant everywhere a wait happens:

```go
ch := gate.Changed()      // 1. take the channel FIRST
if gate.Accepting() { … } // 2. then read the state
select {                  // 3. wait
case <-ch:
case <-ctx.Done():
}
```

A flip between 1 and 2 closes `ch` (the flip happened after `ch` was taken,
and every flip closes the then-current channel), so 3 returns immediately and
the loop re-derives state. A flip before 1 is visible in 2. No flip can be
missed; no timer is needed.

- **TCP/pickle** (`serveGated`): while accepting, block in `ln.Accept()` with
  **no deadline**. A watcher goroutine (started by `serveGated` via `base.Go`)
  runs the pattern above with one job: when it observes paused, it calls
  `base.closeGateListener()`, which unblocks `Accept` with
  `net.ErrClosed`; the serve loop then enters its pause branch (close tracked
  conns, `rejected += n`, `paused=1`, log), then waits with the pattern to
  re-bind on resume. Re-check `accepting()` after a wake and before acting so
  a fast pause→resume pair cannot close a fresh listener.
- **UDP** (`receiveWorker`): blocking `ReadFromUDP`, no read deadline. The
  gate state is re-checked (`accepting()`) per received datagram — reads only
  wake on traffic, so there is no idle CPU; datagrams arriving while paused
  are dropped and counted (`rejected`). The `paused` gauge is maintained by a
  small watcher goroutine using the same pattern (UDP has no serveGated that
  could maintain it).
- Removed: `gateCheckInterval`, `waitGate`, all `SetDeadline`/timeout
  branches; `nextAcceptDelay`/`sleepCtx`/re-bind retry stay (accept-error
  backoff is unrelated to gate polling).
- Existing tests (`TestTCPRefusesWhilePaused`, `TestPickleRefusesWhilePaused`,
  `TestUDPDropsWhilePaused`, backoff test, the HTTP/gRPC gate tests) must stay
  green unchanged; new test `TestGateFlipInsideChangedIsNotMissed` uses a fake
  gate whose `Changed()` flips the state on its first two calls (pause, then
  resume) and never gets an explicit `Resume()`: the receiver must reach the
  final accepting state and serve data with no further gate interaction — an
  implementation that loses either flip hangs and the test fails.

## 3. Writer error accounting

### Current code

`writer/writer.go` keeps `broken`/`errLogged` locals. Problems:

- The idle-flush branch calls `outBuf.Flush()`/`cwr.Flush()` and
  `reportWriteError` on **every** 100 ms loop while the chunk is broken
  (bufio keeps a sticky error) → `writeErrors` grows ~10/s and
  `ReportWriteError` (forced pause) is re-issued per tick.
- `write()` on an already broken chunk re-attempts I/O on a dead writer and
  re-reports.

### Design

- The worker additionally retains `brokenErr error` (first error of the
  broken chunk).
- `reportWriteError(err)`: if the chunk is already broken → **no-op** (no
  count, no `ReportWriteError`, no log). Otherwise mark broken, store
  `brokenErr`, count `writeErrors`, call `acct.ReportWriteError(err)`, log
  once. One genuinely failed write/flush call = exactly one count.
- `write(b)`: if the chunk is broken, do not touch I/O — fail `b` with
  `brokenErr` when confirm-required, release, return. No count (the failure
  was already counted and reported when the chunk broke).
- Idle-flush branch: skip the flushes entirely while broken (the buffered
  ticker still rotates the chunk on the next tick, as today).
- Public surface: unchanged (`writeErrors` stat, `failWrites` hook and the
  SpaceAccounting calls keep their meanings).

## 4. Budget double-count

### Current code

`spool/budget.go` `Resync()` sums the on-disk size of **all** top-level
`default.*` files including the chunk the writer is currently filling.
`closeChunk()` then `Add()`s that same file's size on rotation → until the
next 60 s resync the budget over-counts the in-progress chunk by 100 %. With
`max-size` set that can pause ingestion spuriously.

### Design

- `spool`:
  ```go
  type InProgressFunc func(path string) bool
  func (b *Budget) SetInProgress(fn InProgressFunc) // nil = none; guarded by b.mu
  ```
  `Resync` skips files for which `fn(fullPath)` returns true (the writer keys
  `inProgress` by full path, so `Resync` passes the joined path).
- `carbon/app.go`: after the writer is created (`app.Writer = writerRef`)
  call `app.Budget.SetInProgress(app.Writer.IsInProgress)`. The budget is
  created and started **before** the writer (app.Start order), so `fn` is
  installed while the writer has no in-progress files (its `Start()` comes
  after) — no window where a real in-progress file is missed. The setter is
  mutex-guarded because the budget's 60 s resync loop may already be running.
- Window between rotation-`Add` and the next resync is now consistent:
  resync excludes the (new) in-progress file, the writer's `Add` accounts it.

## Approaches considered

- lz4: v3 (transitional module path, same bugs) rejected; staying on v2
  rejected (unmaintained); fixture-first ordering chosen over "trust the
  format" because the fixture makes the upgrade contract a runnable test.
- Gate: keeping the 100 ms poll and only tightening it rejected — the polling
  wakeups are the defect; the `Changed()`-before-`Accepting()` pattern is the
  standard idiom and removes all timers.
- Error accounting: rate-limiting the count rejected — the correct rule is
  "one count per failed call", achieved by not retrying a broken chunk.
- Budget: tracking in-progress bytes incrementally (Add on open, release-add
  on close) rejected as more moving parts than one predicate at resync time.

## Risks

- v4 API drift between versions: every API used is verified against the
  pinned module `v4.1.35` (source read in the module cache):
  `NewWriter(...).Apply(...)` before first Write, `Flush`/`Close` present,
  no `Header` struct, no `Extension` constant.
- Watcher goroutines must die on `ctx.Done()` (they run via `base.Go`); a
  leaked watcher would close a re-bound listener.
- The broken-chunk skip means a buffer arriving after rotation-but-before-the-
  tick belongs to the *new* chunk (normal path) — no data-loss window, ENOSPC
  buffers fail exactly once.
