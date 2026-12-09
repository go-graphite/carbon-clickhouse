# Review Follow-ups Implementation Plan (lz4 v4, gate without polling, writer errors, budget resync)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** four independent review follow-ups land on branch `followups` (base `1b1540f`, never switch branches): the lz4 dependency moves to v4 with proven v2-spool compatibility, the receivers drop all gate polling for the race-free wait pattern, the writer stops re-counting errors on a broken chunk, and the spool budget stops double-counting the in-progress chunk.

**Architecture:** no structural redesign. Task 1 is a dependency swap with a committed v2 fixture as the compatibility contract; Tasks 2–4 are local changes in `receiver`, `writer` and `spool` with wiring in `carbon/app.go`. The four tasks are independent (they touch disjoint files except that no task depends on another's output).

**Tech Stack:** Go 1.26+ (toolchain here is go1.27.4), Go modules with `-mod=vendor`, `github.com/pierrec/lz4/v4 v4.1.35`, zap, stdlib `testing`.

**Spec:** `docs/superpowers/specs/2026-12-09-followups-design.md`

## Global Constraints

- Branch `followups` is already checked out — do not switch or rebase it; one commit per task.
- `GOFLAGS=-mod=vendor` for all builds and tests. After any dependency change always finish with `go mod tidy && go mod vendor` and keep `vendor/` consistent.
- Tests: `GOFLAGS=-mod=vendor nice -n 19 go test -race -p 4 ./...` before every commit; never more than 4 parallel jobs. No temp files under `$HOME` (use `t.TempDir()`/`os.MkdirTemp("", ...)` with `TMPDIR` as-is).
- On-disk spool format and layout stay unchanged (`<data>/default.<ns>[.lz4]`, `_` prefix = finished); config keys unchanged (`[data] compression`, `compression-level`).
- LZ4 output stays the standard LZ4 frame format: v4 reads v2-written spool chunks (pinned by `TestReadV2Lz4Fixture`); new v4 chunks need not be readable by an old binary.
- No new exported API beyond the signatures listed per task; no behaviour changes outside the four items (no protobuf regeneration).
- API expectations verified against the actual fetched module `github.com/pierrec/lz4/v4@v4.1.35` (source in the module cache), not memory: v4 has **no** `Header` struct and **no** `Extension` constant; options are `Writer.Apply(...Option)` (legal right after `NewWriter`, before the first Write); defaults are `Block4Mb` + checksum **on**; `Extension`-like naming does not exist — hence `Lz4Extension`. (`go run <file>.go` accepts a `//go:build ignore` file passed explicitly — used by the Task 1 generator; verified.)

## Review Focus

1. **Old spool files survive the upgrade** — a `.lz4` fixture written by the v2 writer (committed, generated before the import swap) is read back by the v4-based reader with exact records. Test: Task 1 `TestReadV2Lz4Fixture`.
2. **A gate flip inside `Changed()` is never missed** — a fake gate that flips state inside its own `Changed()` calls (pause on call 1, resume on call 2, no explicit `Resume()` ever) still leaves the TCP receiver serving and the paused gauge back at 0. Test: Task 2 `TestGateFlipInsideChangedIsNotMissed`.
3. **A broken chunk is neither re-flushed nor re-counted** — with the `failWrites` hook armed, one burst of buffers on one chunk produces exactly one `writeErrors` count and one `ReportWriteError`, every buffer fails, and a buffer after the hook clears confirms. Test: Task 3 `TestWriteErrorAccountedOncePerChunk`.
4. **Resync does not double-count the chunk being written** — `Resync` with `SetInProgress` skips that file; clearing the fn counts it again. Test: Task 4 `TestBudgetResyncSkipsInProgress`.
5. **UDP pause without polling still drops and resumes cleanly** — datagrams sent while paused are dropped and counted, and delivery resumes without any timer. Test: Task 2, existing `TestUDPDropsWhilePaused` (must stay green unmodified).

---

### Task 1: lz4 v2 → v4 with spool compatibility

**Files:**
- Modify: `go.mod`, `go.sum`, `vendor/**` (`github.com/pierrec/lz4` out, `github.com/pierrec/lz4/v4 v4.1.35` in), `writer/writer.go`, `helper/RowBinary/reader.go`, `uploader/write_test.go`, `README.md` (comment at the `compression-level` sample: levels ≥1 are LZ4HC-class levels 1–9 of the v4 family, out-of-range values are clamped).
- Create: `helper/RowBinary/testdata/genlz4v2/main.go` (`//go:build ignore`, `package main`), `helper/RowBinary/testdata/lz4_v2_fixture.lz4` (generated, committed), `helper/RowBinary/lz4_compat_test.go`, `writer/lz4_level_test.go`.

**Interfaces:**
- Produces:
  ```go
  // helper/RowBinary/reader.go
  const Lz4Extension = ".lz4"   // replaces lz4.Extension (v4 has no such constant)

  // writer/writer.go (unexported helper, exercised by writer/lz4_level_test.go)
  func lz4CompressionLevel(level int) lz4.CompressionLevel
  ```
- Mapping (exact, spec §1): `0 → lz4.Fast`; `1..9 → lz4.Level1..lz4.Level9`; `>9 → lz4.Level9`; `<0 → lz4.Fast`. Out-of-range values are **clamped, not rejected**, with one Warn log in `Writer.New` ("clamping compression-level"). Rationale: existing installations must still start after upgrading.
- Writer construction per chunk (replaces the `lz4Header lz4.Header` field with `lz4Options []lz4.Option` built once in `New`):
  ```go
  lz4w := lz4.NewWriter(out)
  if err := lz4w.Apply(w.lz4Options...); err != nil { /* treat like a chunk-open failure: log, continue OpenLoop */ }
  // lz4Options = []lz4.Option{
  //     lz4.BlockSizeOption(lz4.Block4Mb),
  //     // no ChecksumOption: v4's default (frame/content checksum ON) matches v2, whose
  //     // Header.NoChecksum=false wrote a content checksum (reviewer amendment)
  //     lz4.CompressionLevelOption(lz4CompressionLevel(compLevel)),
  // }
  ```
  An `Apply` error is only possible for programmer errors (options are pre-validated by clamping); it is handled inside the existing `OpenLoop` retry, same as a file-open error.
- Reader (`helper/RowBinary/reader.go`): `rdr = lz4.NewReader(fd)` unchanged in shape, new import; suffix check uses `Lz4Extension`. `compWriter` interface (`Write/Flush/Close`) is unchanged — v4 `*lz4.Writer` satisfies it.
- `uploader/write_test.go` `writeFile`: same options inside the test (`BlockSizeOption(Block4Mb)`, default checksum, level via a 4-line local copy of the clamp: `0 → Fast`, else `min(max(n,1),9)` mapped to `Level1..Level9`; no log needed in a test helper). Signature of `writeFile` unchanged.
- Fixture generator (`testdata/genlz4v2/main.go`, `//go:build ignore`): a v2 writer with exactly the old default header — `lz4.Header{BlockMaxSize: 4 << 20, CompressionLevel: 0}` — wrapping `testdata/lz4_v2_fixture.lz4`; writes 3 records via `RowBinary.WriteBuffer.WriteGraphitePoint` with `now := uint32(1559465760)`, points `("a.b", 1.5)`, `("c.d", 2.5)`, `("e.f", 3.5)`, timestamps `now`, `now+1`, `now+2`, version = timestamp, date field `RowBinary.TimestampToDays(ts)` per record. `Close()` the writer (frame trailer must be present, or the file is truncated — the reader must see exactly 3 records then EOF).

- [ ] **Step 1: Generate the fixture BEFORE touching go.mod.** Write `helper/RowBinary/testdata/genlz4v2/main.go` against the still-v2 module, run `GOFLAGS=-mod=mod go run helper/RowBinary/testdata/genlz4v2/main.go helper/RowBinary/testdata/lz4_v2_fixture.lz4`, and sanity-check with the current (v2) reader that it yields the 3 records (`go test -run XXX helper/RowBinary` compiles; a quick manual check or the Step 3 test — which passes even at this point — both fine). Sanity-check the file is a valid LZ4 frame (`xxd | head -1` shows magic `04 22 4D 18`). Add a header comment in the generator: how to regenerate, and that the fixture must never be rewritten.
- [ ] **Step 2: Write failing tests** — `helper/RowBinary/lz4_compat_test.go`:
  - `TestReadV2Lz4Fixture`: `NewReader("testdata/lz4_v2_fixture.lz4", false)`; `ReadRecord` loop yields exactly the 3 records above (assert `Value()`, `Timestamp()`, `Days() == TimestampToDays(Timestamp())` and decoded name via the existing reader accessors), then `io.EOF`. Also one `reverse=true` read asserting the name comes back reversed component-wise (guards the shared parse path).
  - `TestLz4RoundTripV4`: write the same 3 records with a v4 writer using the production options into `t.TempDir()` + `/rt.lz4` (suffix drives decompression in `NewReader`), read back, assert identical records. (This test needs the v4 module → FAILs at this step with an import error.)
  - `writer/lz4_level_test.go` `TestLz4CompressionLevelMapping`: `lz4CompressionLevel(0)==lz4.Fast`, `(1)==lz4.Level1`, `(9)==lz4.Level9`, `(17)==lz4.Level9`, `(-3)==lz4.Fast`.
- [ ] **Step 3:** `GOFLAGS=-mod=vendor go test -race ./helper/RowBinary/ ./writer/` → FAIL (v4 not vendored / `lz4CompressionLevel` missing). Confirm `TestReadV2Lz4Fixture` passes here too if run against the v2 code — it must not be the only compatibility signal; the point of the fixture is that Step 4 swaps the reader underneath it.
- [ ] **Step 4:** `go get github.com/pierrec/lz4/v4@v4.1.35`; `go mod tidy`; `go mod vendor`. Swap imports in `writer/writer.go`, `helper/RowBinary/reader.go`, `uploader/write_test.go`; implement the interfaces above (delete the `lz4Header` field, add `lz4Options`, clamp+Warn in `New`, `Apply` per chunk, `Lz4Extension` constant used by both writer and reader). `git status` must show go.mod/go.sum/vendor consistent (v2 gone, v4 vendored); `GOFLAGS=-mod=vendor go vet ./...` clean.
- [ ] **Step 5:** `GOFLAGS=-mod=vendor nice -n 19 go test -race -p 4 ./...` → PASS (incl. the whole `uploader` suite and the e2e-adjacent writer tests); `make` builds.
- [ ] **Step 6:** Commit `feat(lz4): migrate to pierrec/lz4 v4 with v2 spool compatibility fixture`.

---

### Task 2: Receiver gate without polling

**Files:**
- Modify: `receiver/admission.go`, `receiver/udp.go`
- Test: `receiver/admission_test.go` (extend)

**Interfaces:**
- Consumes: `Admission` (`Accepting()`, `Changed()`) — unchanged.
- Produces (all in `receiver/admission.go`):
  ```go
  // watchGateListener runs the Changed()-before-Accepting() loop and closes
  // the current gate listener (base.closeGateListener) when it observes the
  // gate paused, which unblocks a blocking Accept with net.ErrClosed.
  // Started by serveGated via base.Go; exits on ctx.Done().
  func (base *Base) watchGateListener(ctx context.Context)

  // watchPausedGauge runs the same loop maintaining only base.stat.paused
  // (boolToPaused(!accepting())). Started by UDP.Listen via rcv.Go; exits on
  // ctx.Done(). UDP needs it because it has no serveGated loop.
  func (base *Base) watchPausedGauge(ctx context.Context)
  ```
- Removed: `gateCheckInterval`, `(base *Base) waitGate`, every `SetDeadline` call and `net.Error.Timeout()` branch. Kept: `nextAcceptDelay`, `sleepCtx`, `rebindRetryDelay`, `serveGated(ctx, addr, handle)` signature, all stat fields.
- Loop invariants (both watchers and the rewritten `serveGated`): **take `ch := base.gateChanged()` first, then read `base.accepting()`, then `select { <-ch, <-ctx.Done() }`**; after every wake re-derive from scratch (watchers re-check `accepting()` before closing, so a pause→resume pair cannot close a fresh listener). If `gateChanged()` is nil (no admission), the watcher returns immediately and `serveGated` never takes the paused branch (its first `accepting()` is true forever).
- `serveGated` shape: accept branch blocks in `ln.Accept()` with no deadline; `net.ErrClosed` → `ln = nil`, loop (watcher closed it, or shutdown — the `ctx.Done()` branch at loop top decides); other errors keep the existing 5 ms→1 s backoff. Pause branch unchanged in bookkeeping (`paused=false→true`, `paused` gauge 1, `closeGateListener`, `ln=nil`, `closeTrackedConns`, `rejected += n`, one Warn log), then the race-free wait; on wake, loop re-derives (still paused → wait again; accepting → re-bind, gauge 0, Info log).
- `udp.go receiveWorker`: blocking `ReadFromUDP` (no deadline ever); on each datagram `if !rcv.accepting() { rejected += 1; continue }` before parsing; drop the `paused`-local computation and the timeout branch. `UDP.Listen` starts `rcv.Go(rcv.watchPausedGauge)` alongside `receiveWorker`.

- [ ] **Step 1: Write failing test** in `receiver/admission_test.go`:
  - `flippingGate`: wraps `fakeGate`; overrides `Changed()` to flip state on its 1st call (to paused) and 2nd call (back to accepting) before returning the current channel; no other flips ever.
  - `TestGateFlipInsideChangedIsNotMissed`: TCP receiver on `127.0.0.1:0` with `flippingGate`; the test never calls `Pause`/`Resume`. Within 3 s: `net.DialTimeout` to `Addr()` succeeds; send `a.b 1.5 <now>\n` → buffer arrives on writeChan with the right point; `paused` gauge == 0 via `Stat`. (Any implementation that misses a flip blocks in a wait that never returns → dial timeout → FAIL. With the current 100 ms-polling code this test also passes — its job is to pin the new implementation, and Steps 2–3 remove the code path that could regress it.)
  - The existing `TestUDPDropsWhilePaused`, `TestTCPRefusesWhilePaused`, `TestPickleRefusesWhilePaused`, `TestAcceptBackoff` must stay green **unmodified** (Review Focus 5).
- [ ] **Step 2:** `GOFLAGS=-mod=vendor go test -race -run 'FlipInsideChanged' ./receiver/` → FAIL.
- [ ] **Step 3:** Implement per Interfaces: both watchers, the rewritten `serveGated` (blocking Accept, no deadlines, race-free pause wait), the reworked `receiveWorker`, `UDP.Listen` wiring. Delete `gateCheckInterval`/`waitGate` (compiler proves no user left — `go vet` clean).
- [ ] **Step 4:** `GOFLAGS=-mod=vendor nice -n 19 go test -race -count=3 ./receiver/` → PASS (whole package, including the untouched gate tests and `tcp_test.go`/`plain_test.go`); `go vet ./receiver/`.
- [ ] **Step 5:** Commit `fix(receiver): gate waits on Changed() without polling; close listener via watcher`.

---

### Task 3: Writer error accounting

**Files:**
- Modify: `writer/writer.go` (worker closure only)
- Test: `writer/writer_test.go` (extend; existing `failWrites` hook and fake `SpaceAccounting` are reused)

**Interfaces:**
- No new exported identifiers; `New`, `Stat`, `SpaceAccounting`, the `failWrites` hook and the `writeErrors` stat keep their exact signatures/meanings.
- Behaviour decision (worker-local state `brokenErr error` alongside `broken bool`):
  - `reportWriteError(err)`: if `broken` → no-op (no `writeErrors` bump, no `acct.ReportWriteError`, no log). Else: `broken = true`, `brokenErr = err`, bump `writeErrors`, `acct.ReportWriteError(err)`, log once. One genuinely failed write/flush call == exactly one count and one report.
  - `write(b)`: at the top, `if broken { if b.ConfirmRequired() { b.Fail(brokenErr) }; b.Release(); return }` — no I/O retry on the dead writer, no additional count (the failure was counted when the chunk broke).
  - Idle-flush branch (the `default:` arm): skip `outBuf.Flush`/`cwr.Flush` and the `failWrites` check entirely while `broken`; the buffered `tickerC` still rotates the chunk on the next tick.
  - Rotation resets `broken`, `errLogged`, `brokenErr` exactly as today; per-chunk "log at most once" is now implied by the `broken` guard.
- Net effect: while a chunk is broken, at most one count/report per chunk regardless of how many buffers arrive or how many idle cycles pass; a fresh chunk after rotation accounts its own first failure.

- [ ] **Step 1: Write failing test** `TestWriteErrorAccountedOncePerChunk` in `writer/writer_test.go` (reusing the recording fake from `TestWriterFailsConfirmOnWriteError`):
  - `inputChan` with capacity ≥ 5 **pre-loaded** with 5 confirm-required buffers, hook `w.failWrites.Store(&syscall.ENOSPC-style error)` armed before `Start()`, long chunk interval, `switchSize 0`.
  - Worker drains the burst within the first 100 ms tick → within ~80 ms of `Start()`: `writeErrors == 1`, fake `ReportWriteError` call count == 1 (with the error), and all 5 buffers' errorChan carry `syscall.ENOSPC` and none confirm. (Pre-loading removes the race between "send" and the 100 ms rotation tick — the burst cannot straddle a rotation.)
  - Immediately after the measurement (still inside the first 100 ms window), clear the hook, then wait ≤ 3 s for rotation (a new name in `inProgress`, same as the existing test) and send one more confirm-required buffer → it confirms. Final assertion: `writeErrors == 1` and `ReportWriteError` call count == 1 (with the hook clear no further failure can occur, and the cleared window excludes the post-rotation idle flush from counting). Assert `writtenBytes > 0` at the end.
- [ ] **Step 2:** `GOFLAGS=-mod=vendor go test -race -run TestWriteErrorAccountedOncePerChunk ./writer/` → FAIL (current code counts ~1 per 100 ms idle flush and re-reports per write).
- [ ] **Step 3:** Implement the three behaviour changes in `writer/writer.go`. Check the existing `TestWriterFailsConfirmOnWriteError` still passes (it asserts rotation within 300 ms and confirm-after-clear — both preserved; it uses a single buffer so the burst invariant does not apply).
- [ ] **Step 4:** `GOFLAGS=-mod=vendor nice -n 19 go test -race -count=3 ./writer/ ./carbon/` → PASS.
- [ ] **Step 5:** Commit `fix(writer): account each write error once; skip flushes on broken chunks`.

---

### Task 4: Budget resync skips the in-progress chunk

**Files:**
- Modify: `spool/budget.go`, `carbon/app.go`
- Test: `spool/budget_test.go` (extend)

**Interfaces:**
- Produces:
  ```go
  // spool/budget.go
  type InProgressFunc func(path string) bool

  // SetInProgress registers a predicate that Resync consults with the full
  // file path of every top-level "default.*" candidate; files for which it
  // returns true are excluded from the resync total (they are accounted
  // incrementally by the writer's Add on rotation). nil disables it. Safe to
  // call while the budget loop runs (guarded by b.mu, like forced/pauses).
  func (b *Budget) SetInProgress(fn InProgressFunc)
  ```
- `Resync`: inside the existing loop over `default.*` regular files, `continue` when the predicate is set and returns true for `filepath.Join(b.path, entry.Name())` (the writer keys `inProgress` by full path — `writer.IsInProgress` takes the joined path). Predicate read under `b.mu` per file (cheap; resync runs at most every 60 s).
- Wiring (`carbon/app.go`, inside `App.Start`, right after `app.Writer = writerRef` and **before** `app.Writer.Start()`): `app.Budget.SetInProgress(app.Writer.IsInProgress)`. Order note: the budget is created and started earlier in `Start()` (its first `Resync` happens in `Budget.Start`), but at that moment the writer exists-not-yet-started, so no in-progress file can exist before the predicate is installed; the predicate is never observed mid-installation because `SetInProgress` takes `b.mu` and `Resync` reads it under the same mutex.
- Everything else in `spool` and `writer` unchanged.

- [ ] **Step 1: Write failing test** `TestBudgetResyncSkipsInProgress` in `spool/budget_test.go` (same helpers as `TestBudgetResync`: temp dir, fake free-space fn):
  - Files `default.1` (10 B) and `default.2` (20 B). `b := NewBudget(dir, cfg, fakeFree)`; `SetInProgress(func(p string) bool { got = append(got, p); return p == filepath.Join(dir, "default.1") })`; `Resync()` → `size == 20` and `got` contains exactly the two full paths (assert the joined-path contract). `SetInProgress(nil)`; `Resync()` → `size == 30`.
- [ ] **Step 2:** `GOFLAGS=-mod=vendor go test -race -run TestBudgetResyncSkipsInProgress ./spool/` → FAIL (`SetInProgress` undefined).
- [ ] **Step 3:** Implement `InProgressFunc` + `SetInProgress` + the `Resync` skip; wire `carbon/app.go` per the order note above.
- [ ] **Step 4:** `GOFLAGS=-mod=vendor nice -n 19 go test -race -p 4 ./...` → PASS (full suite, incl. `TestAppPausesAndRecovers` and all budget tests).
- [ ] **Step 5:** Commit `fix(spool): resync skips the chunk the writer is filling`.
