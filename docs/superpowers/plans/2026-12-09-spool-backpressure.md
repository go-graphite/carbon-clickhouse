# Spool Budget and Backpressure Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** carbon-clickhouse spools to disk while ClickHouse is down, never fills the disk, stops accepting at a configured limit until the spool has drained, and cleans up by itself, without CPU burn.

**Architecture:** A new `spool.Budget` tracks spool size and free space and exposes an `Accepting()` / `Changed()` gate. Receivers consult the gate (close listeners / 503 / Unavailable / drop). The writer reports sizes and write errors to the budget and re-links orphaned chunks on every sweep. Uploaders are fed by writer events, retry with a shared backoff and probe `/ping` while failing.

**Tech Stack:** Go (module mode with `-mod=vendor`), `golang.org/x/sys/unix` (already vendored), `google.golang.org/grpc/{status,codes}` (already vendored), zap, testify.

**Spec:** `docs/superpowers/specs/2026-12-09-spool-backpressure-design.md`

## Global Constraints

- No new third-party modules; build must pass with `GOFLAGS=-mod=vendor` (`make`, `make test`).
- On-disk layout unchanged: `<data>/default.<ns>[.lz4]`, `<data>/<table>/default.<ns>` symlinks, `_` prefix = finished.
- Config keys: `[data] max-size` (Size, default `0` = unlimited), `[data] min-free` (Size, default `1g`).
- Pause when `max-size > 0 && size >= max-size`, or `free < min-free`, or forced by ENOSPC/EDQUOT. Resume when `(max-size == 0 || size <= max-size*9/10) && free >= min-free + min-free/10`.
- Budget check interval 1 s; size resync interval 60 s; uploader rescan interval 30 s; writer sweep interval 10 s.
- Uploader backoff: 1 s initial, ×2, max 60 s, ±20 % jitter; shared by all threads of one uploader.
- Accept-error backoff: 5 ms initial, ×2, max 1 s.
- HTTP pause response: status 503, header `Retry-After: 30`. gRPC pause: `codes.Unavailable`, message `"carbon-clickhouse spool full"`.
- New metric names (exact): budget `size`, `free`, `accepting`, `pauses` under module `spool`; receivers `paused` (gauge 0/1), `rejected` (counter); writer `writeErrors`.
- Run tests with limited parallelism: `go test -race -p 4 ./...`.

## Review Focus

1. **`min-free` larger than current free space at startup** → daemon starts, logs a warning, stays paused (no crash, no exit). Test: Task 1 `TestBudgetStartsPausedWhenDiskLow`.
2. **Usage hovering between pause and resume thresholds** → state must not flip (no relay reconnect storm). Test: Task 1 `TestBudgetHysteresis`.
3. **Pause while a request is in flight** (gRPC `StoreSync` waiting for confirm, HTTP body being processed) → that request completes normally; only new ones are rejected. Test: Task 5 `TestGRPCInFlightCompletesAcrossPause`.
4. **ClickHouse URL with credentials in the query string or a path prefix** (`http://proxy/ch/?user=u&password=p`) → ping hits `http://proxy/ch/ping`, and logged URLs never contain the password. Test: Task 4 `TestPingURL`.
5. **Disk full in the middle of a chunk** → confirm-required buffers are failed (not confirmed), the writer rotates to a fresh file, and writing resumes once space is back. Test: Task 3 `TestWriterFailsConfirmOnWriteError`.

---

### Task 1: `spool.Budget`

**Files:**
- Create: `spool/budget.go`, `spool/statfs.go`, `spool/budget_test.go`

**Interfaces:**
- Produces:
  ```go
  package spool
  type FreeSpaceFunc func(path string) (free uint64, err error)
  func StatfsFree(path string) (uint64, error)          // statfs.go, unix.Statfs: Bavail*Bsize
  type Config struct { MaxSize, MinFree int64 }
  func NewBudget(path string, cfg Config, free FreeSpaceFunc) *Budget
  func (b *Budget) Start() error                         // Resync + evaluate once, then 1 s loop (60 s resync); embeds stop.Struct
  func (b *Budget) Stop()
  func (b *Budget) Accepting() bool
  func (b *Budget) Changed() <-chan struct{}             // closed on the next Accepting flip; call again for the next one
  func (b *Budget) Add(n int64)
  func (b *Budget) Release(n int64)
  func (b *Budget) ReportWriteError(err error)           // ENOSPC/EDQUOT (errors.Is with syscall.ENOSPC/EDQUOT) → force pause + evaluate now
  func (b *Budget) Resync() error                        // sum sizes of "default.*" regular files in path (top level only)
  func (b *Budget) Evaluate()                            // apply thresholds now (exported for tests and writer)
  func (b *Budget) Stat(send func(metric string, value float64)) // size, free, accepting, pauses
  ```
  Broadcast: keep a `chan struct{}` guarded by a mutex; on flip close it and replace it. Forced pause clears only on an `Evaluate` that meets the resume condition.

- [ ] **Step 1: Write failing tests** in `spool/budget_test.go` using a fake `FreeSpaceFunc` backed by an `atomic.Uint64`:
  - `TestBudgetPausesOnMaxSize`: MaxSize=1000, MinFree=0; `Add(1000)`; `Evaluate()` → `Accepting()==false`; `Changed()` channel obtained before was closed.
  - `TestBudgetPausesOnMinFree`: MinFree=100, free=99 → paused; free=111 → accepting (100+10).
  - `TestBudgetHysteresis`: MaxSize=1000; Add(1000) → paused; Release(50) (size 950) → still paused; Release(50) (size 900) → accepting; Add(50) (950) → still accepting.
  - `TestBudgetForcedByENOSPC`: `ReportWriteError(fmt.Errorf("write: %w", syscall.ENOSPC))` → paused even with plenty of free; next `Evaluate()` with plenty free → accepting. `ReportWriteError(io.ErrShortWrite)` → no state change.
  - `TestBudgetResync`: temp dir with `default.1` (10 B), `default.2.lz4` (20 B), `other` (5 B), subdir `graphite/default.3` → size 30.
  - `TestBudgetStartsPausedWhenDiskLow`: free < MinFree at `Start()` → `Start()` returns nil, `Accepting()==false`.
  - `TestBudgetStat`: emits exactly `size`, `free`, `accepting`, `pauses`; `pauses` counts transitions to paused and resets after read.
- [ ] **Step 2:** `go test -race ./spool/` → FAIL (package missing).
- [ ] **Step 3:** Implement `spool/budget.go` and `spool/statfs.go` per the interfaces and Global Constraints thresholds. Log state flips at Warn (pause, with reason `max-size`/`min-free`/`write-error`) and Info (resume).
- [ ] **Step 4:** `go test -race ./spool/` → PASS.
- [ ] **Step 5:** Commit `feat(spool): add disk budget with pause/resume hysteresis`.

---

### Task 2: Receiver admission gate

**Files:**
- Create: `receiver/admission.go`, `receiver/admission_test.go`
- Modify: `receiver/base.go` (fields + stats), `receiver/receiver.go` (option), `receiver/tcp.go`, `receiver/pickle.go`, `receiver/udp.go`

**Interfaces:**
- Consumes: nothing from Task 1 directly (interface below is satisfied by `*spool.Budget`).
- Produces:
  ```go
  type Admission interface { Accepting() bool; Changed() <-chan struct{} }
  func WithAdmission(a Admission) Option                 // default: always accepting
  func (base *Base) accepting() bool
  // stats on Base: paused (int64 gauge), rejected (uint64 counter)
  // shared by TCP and Pickle:
  func (base *Base) serveGated(ctx context.Context, addr *net.TCPAddr, handle func(net.Conn)) error
  ```
  `serveGated`: binds immediately (returns bind error to `Listen` as today), stores the bound address (so `Addr()` stays stable for port 0 by re-binding the *bound* port), then loops: if paused → close listener, close all tracked conns (`rejected += n`), set `paused=1`, wait on `Changed()`/ctx, re-bind (retry every 1 s on error, log); accept loop with 5 ms→1 s backoff on non-closed errors. Track active conns in `map[net.Conn]struct{}` under a mutex.

- [ ] **Step 1: Write failing tests** in `receiver/admission_test.go` with a fake gate (`atomic.Bool` + broadcast chan):
  - `TestTCPRefusesWhilePaused`: start TCP on `127.0.0.1:0`; dial OK; pause → existing conn reads EOF within 2 s, new `net.DialTimeout` fails with connection refused; resume → dial OK on the same `Addr()` within 3 s; send `a.b 1 <now>\n` and receive it on writeChan.
  - `TestPickleRefusesWhilePaused`: same shape for pickle.
  - `TestUDPDropsWhilePaused`: pause → send datagram → nothing on writeChan within 200 ms, `rejected==1` in `Stat`.
  - `TestAcceptBackoff`: unit-test the backoff helper: `nextAcceptDelay(0)==5ms`, doubling, capped at `1s`.
- [ ] **Step 2:** `go test -race -run 'Paused|Backoff' ./receiver/` → FAIL.
- [ ] **Step 3:** Implement `admission.go`; replace the accept loops in `tcp.go` / `pickle.go` `Listen` with `serveGated`; gate `udp.go` `receiveWorker`; add `paused`, `rejected` to the `SendStat` lists of TCP, Pickle, UDP.
- [ ] **Step 4:** `go test -race ./receiver/` → PASS (including existing `tcp_test.go`, `plain_test.go`).
- [ ] **Step 5:** Commit `feat(receiver): close TCP/pickle listeners and drop UDP while spool is full`.

---

### Task 3: Writer — error handling, accounting, self-healing sweep

**Files:**
- Modify: `writer/writer.go`, `writer/cleanup.go`, `writer/link.go`
- Create: `writer/writer_test.go`

**Interfaces:**
- Produces:
  ```go
  type SpaceAccounting interface { Add(n int64); Release(n int64); ReportWriteError(err error) }
  func New(in chan *RowBinary.WriteBuffer, path string, switchSize int64, autoInterval *config.ChunkAutoInterval,
      compAlgo config.CompAlgo, compLevel int, uploaders []string,
      onFinish func(string) error, acct SpaceAccounting) *Writer   // acct may be nil
  func (w *Writer) Uploaded(name string)   // name = base name "default.<ns>[.lz4]"; tries Cleanup for that one file, Release(size) on removal
  ```
- Behaviour:
  - Write/flush error in `write()` or the idle flush: increment `writeErrors`, `acct.ReportWriteError(err)`, `Fail` confirm-required buffers, mark current chunk broken → next `tickerC` rotates regardless of interval. Log at most once per chunk.
  - On rotation, `os.Stat` the closed file and `acct.Add(size)` before calling `onFinish`.
  - `Cleanup()` sweep (now every 10 s, not every chunk interval): for every top-level `default.*` that is not `IsInProgress` and not fully finished, call `Link()` (idempotent) — this repairs links lost on ENOSPC. Removed files → `acct.Release(size)` (stat before remove). Continue past per-file errors (log, keep going) instead of returning on the first one.

- [ ] **Step 1: Write failing tests** in `writer/writer_test.go` (fake `SpaceAccounting` recording calls):
  - `TestCleanupRelinksOrphans`: data dir with `default.1` and no link in `graphite/`; run `Cleanup()` → `graphite/default.1` symlink exists. A file in `inProgress` is not linked.
  - `TestCleanupContinuesPastErrors`: two finished files, first one's `_` link removal fails (make it a non-empty directory) → second file still removed, `Release` called for it.
  - `TestUploadedRemovesWhenAllTablesDone`: tables `a`,`b`; `_default.1` only in `a` → `Uploaded("default.1")` keeps file; add `b/_default.1` → removed, `Release(size)` called once.
  - `TestRotationReportsSize`: write 3 buffers, force rotation (switchSize small) → `Add` called with the on-disk size of the closed file.
  - `TestWriterFailsConfirmOnWriteError`: start writer; set the unexported test hook `w.failWrites atomic.Pointer[error]` to `syscall.ENOSPC` (checked in `write()` and the idle flush before touching `outBuf`); send a confirm-required buffer → `syscall.ENOSPC` arrives on its errorChan; fake `ReportWriteError` called with it; clear the hook; within 300 ms (≥ 1 tick) the writer has rotated (a new `default.*` name in `inProgress`) and the next confirm-required buffer confirms.
- [ ] **Step 2:** `go test -race ./writer/` → FAIL.
- [ ] **Step 3:** Implement per Interfaces/Behaviour. Update the single caller in `carbon/app.go` to pass `nil` for `acct` for now (wired in Task 6).
- [ ] **Step 4:** `go test -race ./writer/ ./carbon/` → PASS.
- [ ] **Step 5:** Commit `fix(writer): report write errors, re-link orphaned chunks, account spool size`.

---

### Task 4: Uploader — event queue, shared backoff, ClickHouse ping

**Files:**
- Create: `uploader/backoff.go`, `uploader/backoff_test.go`, `uploader/base_test.go`
- Modify: `uploader/base.go`, `uploader/uploader.go`, all constructors only via `New`

**Interfaces:**
- Produces:
  ```go
  type Uploader interface { Start() error; Stop(); Stat(func(string, float64)); Enqueue(filename string) }
  func New(path, name string, config *Config, onFinished func(name string)) (Uploader, error) // onFinished gets base name after MarkAsFinished
  func (u *Base) Enqueue(filename string)   // filename = base name; joined with u.path (queue/inQueue keep full link paths as today); non-blocking; dedup via inQueue; drop if queue full (rescan catches it)
  func pingURL(raw string) (string, error)  // scheme+host+path joined with "ping", no query, no userinfo
  type backoff struct{ /* min 1s, max 60s, jitter ±20%, mutex */ }
  func (b *backoff) Failure()                     // doubles delay, sets next-allowed time
  func (b *backoff) Success()
  func (b *backoff) Failing() bool
  func (b *backoff) Wait(ctx context.Context) error
  ```
- Behaviour of `uploadWorker` per file: loop { `backoff.Wait`; if `Failing()` → `ping`; ping error → `Failure()`, continue (no parse); `handler(...)`; success → `Success()`, `MarkAsFinished`, `onFinished(base)`, break; `errors.Is(err, fs.ErrNotExist)` → drop, break; other error → `Failure()`, continue }. Always `RemoveFromQueue` on exit; exit on ctx done. `watchWorker` scans once at start, then every 30 s. Log upload URLs only via a redacting helper (strip query and userinfo).

- [ ] **Step 1: Write failing tests**:
  - `backoff_test.go` `TestBackoffSequence`: with jitter disabled via field, delays 1s,2s,4s,…,60s,60s; `Success()` resets; `Wait` returns ctx error when cancelled.
  - `base_test.go` `TestPingURL`: `http://h:8123/?user=u&password=p` → `http://h:8123/ping`; `http://proxy/ch/?x=1` → `http://proxy/ch/ping`; `https://u:p@h/` → `https://h/ping`.
  - `TestUploadRetriesWithBackoffAndPing`: `httptest.Server` returning 500 for INSERT and 500 for `/ping`; points uploader with a 1-file dir and test backoff `min=50ms, max=200ms`; run 1 s → INSERT requests ≤ 2 (only the first attempt parses; later ones stop at the failing ping), ping requests ≥ 2; flip server to 200 → within 1 s the link is renamed to `_default.X` and `onFinished("default.X")` was called exactly once.
  - `TestEnqueueDedup`: `Enqueue` same name twice → one handler call.
  - `TestVanishedFileDropped`: enqueue a name whose symlink target is gone → handler error is `ErrNotExist`, no backoff `Failure()`, not retried.
- [ ] **Step 2:** `go test -race ./uploader/` → FAIL.
- [ ] **Step 3:** Implement. Update `carbon/app.go` call to `uploader.New(..., nil)` for now.
- [ ] **Step 4:** `go test -race ./uploader/ ./carbon/` → PASS (existing `write_test.go`, `index_test.go`, `tagged_test.go` included).
- [ ] **Step 5:** Commit `feat(uploader): event-driven queue, shared backoff and /ping probe`.

---

### Task 5: HTTP and gRPC receivers honour the gate

**Files:**
- Modify: `receiver/prometheus.go`, `receiver/telegraf_http_json.go`, `receiver/grpc.go`
- Test: `receiver/admission_test.go` (extend)

**Interfaces:**
- Consumes: `Admission`, `Base.accepting()`, `rejected`/`paused` stats from Task 2.

- [ ] **Step 1: Write failing tests**:
  - `TestPrometheusPaused503`: pause → POST to `ServeHTTP` via `httptest.NewRecorder` → 503, `Retry-After: 30`, body not read past headers is fine; `rejected` +1. Resume → 204/200 as before.
  - `TestTelegrafPaused503`: same.
  - `TestGRPCPausedUnavailable`: pause → `Store` returns `status.Code(err)==codes.Unavailable`.
  - `TestGRPCInFlightCompletesAcrossPause`: start `StoreSync` with a reader goroutine on writeChan that blocks until the test pauses the gate, then confirms → `StoreSync` returns nil.
- [ ] **Step 2:** `go test -race -run 'Paused|InFlight' ./receiver/` → FAIL.
- [ ] **Step 3:** Check the gate once at the start of `ServeHTTP` / `doStore` only (never mid-request). Add `paused`, `rejected` to their `SendStat` lists.
- [ ] **Step 4:** `go test -race ./receiver/` → PASS.
- [ ] **Step 5:** Commit `feat(receiver): 503/Unavailable for HTTP and gRPC while spool is full`.

---

### Task 6: Wire into App, config, metrics, docs + end-to-end test

**Files:**
- Modify: `carbon/config.go` (`dataConfig.MaxSize config.Size \`toml:"max-size"\``, `dataConfig.MinFree config.Size \`toml:"min-free"\``, default `MinFree = 1<<30`), `carbon/app.go`, `carbon/collector.go`, `README.md` (config section + "Behaviour when ClickHouse is unavailable" section), `deploy/` default config if it is committed rather than generated
- Create: `carbon/app_spool_test.go`

**Interfaces:**
- Consumes: Tasks 1–5.
- `App` gains `Budget *spool.Budget`. Start order: Budget → Uploaders (with `onFinished = func(n string){ app.Writer.Uploaded(n) }`) → Writer (with `onFinish` enqueuing the base name to every uploader, `acct = app.Budget`) → receivers (each with `receiver.WithAdmission(app.Budget)`) → Collector. Stop order: listeners, collector, writer, uploaders, budget.
- Collector: add `spool` module (Budget) and the missing `grpc` module.

- [ ] **Step 1: Write failing test** `TestAppPausesAndRecovers` in `carbon/app_spool_test.go`:
  - fake ClickHouse `httptest.Server` with an `atomic.Bool up`; down → 500 for everything; count INSERT requests.
  - config: temp data dir, one `points` uploader at the fake URL, `chunk-interval = "100ms"`, `max-size = "256k"`, `min-free = "0"`, TCP on `127.0.0.1:0`, everything else disabled, collector disabled.
  - send unique metrics over TCP until a dial is refused (fail test after 20 s); assert spool size on disk ≤ 256 KiB + one chunk + 64 KiB margin.
  - while paused, over 3 s, INSERT requests ≤ 3.
  - set `up=true` → within 15 s a dial succeeds and, after closing it, the data dir holds no `default.*` files within another 15 s.
- [ ] **Step 2:** `go test -race -run TestAppPausesAndRecovers ./carbon/` → FAIL.
- [ ] **Step 3:** Implement wiring, config, collector, README.
- [ ] **Step 4:** `go test -race -p 4 ./...` → PASS; `make` builds; `./carbon-clickhouse -config-print-default | grep -E 'max-size|min-free'` shows both keys.
- [ ] **Step 5:** Run the existing e2e suite as CI does: `make e2e-test && ./e2e-test -config tests -abort -rmi` (needs docker/podman; if unavailable locally, note it and rely on CI).
- [ ] **Step 6:** Commit `feat: pause ingestion at spool limit and recover automatically`.
