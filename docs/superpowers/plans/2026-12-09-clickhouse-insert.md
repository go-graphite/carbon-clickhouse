# ClickHouse Insert Batching and Deduplication Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** After an outage the uploaders turn the spool backlog into few large INSERTs instead of many tiny parts, and every INSERT is idempotently retried via `insert_deduplication_token`, for all 7 uploader types.

**Architecture:** `Base.uploadWorker` forms a batch (up to `max-files-per-insert` files / `max-bytes-per-insert` input bytes) when more files are already queued, and hands the whole file set to the type-specific handler, which streams all files through ONE pipe into ONE `INSERT ... FORMAT RowBinary` carrying `insert_deduplication_token` (hex SHA-256 of uploader name + sorted batch file names). A failed batch is retried as the exact same file set behind the existing shared backoff. Parsers keep their single-file streaming signature; the cached uploaders commit their series cache once per successful batch.

**Tech Stack:** Go 1.26+ (module mode with `-mod=vendor`), stdlib `crypto/sha256`, zap, testify, `net/http/httptest` (tests). No new modules.

**Spec:** `docs/superpowers/specs/2026-12-09-clickhouse-insert-design.md`

## Global Constraints

- No new third-party modules; build with `GOFLAGS=-mod=vendor`. Tests run as `GOFLAGS=-mod=vendor nice -n 19 go test -race -p 4 ./...`. Never more than 4 parallel jobs. No temp files under `$HOME`.
- New `[upload.<name>]` config keys, defaults applied in `uploader.Config.Parse` (the only path through `ReadConfig`, `carbon/config.go`): `max-files-per-insert` (int, default `100`, `<= 0` → default, `1` disables batching), `max-bytes-per-insert` (`config.Size`, default `256m`, `<= 0` → default), `insert-deduplication-token` (`*bool`, default `true`).
- Token: lowercase hex SHA-256 of `uploaderName + "\n" + strings.Join(sortedBaseNames, "\n")`. Same batch file set ⇒ same token; different set or uploader ⇒ different token.
- The INSERT stays `INSERT INTO <table> FORMAT RowBinary`; the token is added as URL query parameter `insert_deduplication_token` and is absent when the key is `false`. `query` parameter, gzip (`compress-data`) and response handling in `insertRowBinary` are unchanged.
- Batch byte budget counts input spool bytes via `os.Stat` (master size behind the per-uploader symlink). The first file is always included, even if it alone exceeds the budget. A vanished file (`fs.ErrNotExist`) is dropped from the batch and never fails the others.
- A failed batch retries the exact same (frozen) file set with the same token, behind the existing shared backoff and `/ping` probe. `onFinished` is called once per survivor after `MarkAsFinished`.
- Metric semantics preserved: `uploaded` counts files (now: survivors of a successful batch), `uploaded_metrics` sums parsed points, `unhandled`/`delay` unchanged.
- With `max-files-per-insert = 1` and `insert-deduplication-token = false` the behaviour must be byte-identical to today: one INSERT per file, no token parameter.

## Review Focus

1. **Batch limits respected** → a worker must never send more than `max-files-per-insert` files nor more than `max-bytes-per-insert` input bytes (first file excepted). Test: Task 2 `TestBatchRespectsLimits`.
2. **Retry consistency** → a failed batch retries the same files with the same token; files that arrive during the failing backoff are NOT smuggled into the retry but handled as a later batch. Test: Task 2 `TestBatchRetryStableToken`.
3. **Cached uploaders (tree/series/index/tagged)** → `existsCache` untouched while the batch fails; committed exactly once after success, deduplicating series present in several batch files. Test: Task 2 `TestCachedBatchCommitOnlyAfterSuccess`.
4. **Vanished file in a batch** → dropped, others still upload in the one INSERT, no marker/error-for-vanished, no spurious `onFinished`. Test: Task 2 `TestBatchDropsVanishedFile`.
5. **Defaults and config compatibility** → `100` / `256m` / `true` applied when the keys are absent, explicit values (incl. `false`, `1`) honoured, `-config-print-default` round-trips them. Test: Task 1 `TestUploaderConfigDefaults` + updated `TestConfigCompat`.

---

### Task 1: Config keys, defaults and the dedup token helper

**Files:**
- Modify: `uploader/config.go` (new `Config` fields + defaults in `Parse`), `carbon/config.go` (`DefaultConfigTOML` upload map), `carbon/config_compat_test.go` (extend `DefaultConfigRoundTrip`)
- Create: `uploader/dedup.go`, `uploader/dedup_test.go`, `uploader/config_test.go`

**Interfaces:**
- Produces:
  ```go
  // uploader/config.go — new fields on Config
  MaxFilesPerInsert        int         `toml:"max-files-per-insert"`        // default 100; 1 = no batching
  MaxBytesPerInsert        config.Size `toml:"max-bytes-per-insert"`        // default 256m
  InsertDeduplicationToken *bool       `toml:"insert-deduplication-token"`  // default true; *bool because TOML cannot tell absent from false

  // Parse(): defaults only — if MaxFilesPerInsert <= 0 → 100; if MaxBytesPerInsert <= 0 → 256 << 20; if InsertDeduplicationToken == nil → true.

  // uploader/dedup.go
  func deduplicationToken(uploaderName string, filenames []string) string // sha256 hex of uploaderName+"\n"+Join(sort(base names),"\n"); ignores order and duplicates of input
  func (u *Base) dedupToken(filenames []string) string                    // "" iff InsertDeduplicationToken is explicitly &false; nil pointer counts as enabled
  ```
  `DefaultConfigTOML` sets the three values explicitly on both default uploaders (`graphite`, `graphite_tree`) so `-config-print-default` shows them; nothing else in `NewConfig` changes.

- [ ] **Step 1: Write failing tests:**
  - `uploader/config_test.go` `TestUploaderConfigDefaults`: (a) `toml.Unmarshal` `type = "points"` into `Config`, `Parse()` → `MaxFilesPerInsert == 100`, `MaxBytesPerInsert.Value() == 256<<20`, `*InsertDeduplicationToken == true`; (b) same with `max-files-per-insert = 5`, `max-bytes-per-insert = "1k"`, `insert-deduplication-token = false` → values preserved after `Parse()`.
  - `uploader/dedup_test.go` `TestDeduplicationToken`: for `deduplicationToken("graphite", []string{"/d/default.12.lz4", "/d/default.3"})` the result equals the independently computed `sha256("graphite\n" + "default.12.lz4\ndefault.3")` hex (base names only, test computes the expectation itself from the documented input format); permutation-invariant (`default.3` before `default.12.lz4` → same); different uploader name → different token; result is 64 lowercase hex chars. `TestDedupTokenDisabled`: a `Base` whose `Config.InsertDeduplicationToken = &f` → `dedupToken` returns `""`; nil pointer → non-empty.
  - `carbon/config_compat_test.go`: in `TestConfigCompat/DefaultConfigRoundTrip` additionally require `cfg.Upload["graphite"].MaxFilesPerInsert == 100`, `cfg.Upload["graphite"].MaxBytesPerInsert.Value() == 256<<20`, `*cfg.Upload["graphite"].InsertDeduplicationToken == true` (after the strict `ReadConfig` round-trip).
- [ ] **Step 2:** `GOFLAGS=-mod=vendor go test -race -run 'UploaderConfigDefaults|DeduplicationToken|DedupToken|ConfigCompat' ./uploader/ ./carbon/` → FAIL (fields/helper missing).
- [ ] **Step 3:** Implement per Interfaces: fields + toml tags, defaults in `Parse`, `dedup.go` (sha256, base names via `path/filepath.Base`, sort), `Base.dedupToken`, and the three explicit values in the `DefaultConfigTOML` upload map. No other behaviour changes.
- [ ] **Step 4:** `GOFLAGS=-mod=vendor go test -race ./uploader/ ./carbon/` → PASS (incl. existing `TestConfigCompat`).
- [ ] **Step 5:** Commit `feat(uploader): add insert batching and dedup-token config keys`.

---

### Task 2: Batch queued files into one INSERT with a stable dedup token

**Files:**
- Modify: `uploader/base.go` (handler field, `uploadWorker`/`handleBatch`/`formBatch`, `insertRowBinary` token parameter, `MarkAsFinished` ErrNotExist log level), `uploader/points.go`, `uploader/cached.go`, `uploader/base_test.go` (extend `fakeClickHouse`, update handler closures)
- Create: `uploader/batch_test.go`

**Interfaces:**
- Produces (all changes stay inside package `uploader`; `uploader.New` and the public API are unchanged):
  ```go
  // base.go — Base.handler field type changes to:
  //   func(ctx context.Context, logger *zap.Logger, filenames []string) (survivors []string, n uint64, err error)
  func (u *Base) formBatch(first string) []string            // [first] when MaxFilesPerInsert <= 1, else non-blocking drain of u.queue
  func (u *Base) handleBatch(ctx context.Context, filenames []string) // replaces handleFile: same backoff/ping/stat flow, batch-wide
  func (u *Base) insertRowBinary(table string, data *io.PipeReader, token string) error // token != "" → q.Set("insert_deduplication_token", token)

  // points.go — installer and method signatures, parseAndFilter unchanged:
  func NewPoints(base *Base, reverse bool) *Points            // installs (u *Points).upload
  func (u *Points) upload(ctx context.Context, logger *zap.Logger, filenames []string) (survivors []string, n uint64, err error)

  // cached.go — cached.parser field CHANGES (reviewer amendment) to take the batch-wide set:
  //   parser func(filename string, out io.Writer, newSeries map[string]bool) (uint64, error)
  // each parser (tree.go, series.go, index.go parseFile, tagged.go) skips keys already in
  // existsCache OR in newSeries and adds the keys it emits to newSeries (instead of
  // allocating its own map). Callers create one map per batch attempt.
  func newCached(base *Base) *cached                          // unchanged installer
  func (u *cached) upload(ctx context.Context, logger *zap.Logger, filenames []string) (survivors []string, n uint64, err error)
  ```
- Behaviour decisions (the only degrees of freedom):
  - `uploadWorker`: on queue receive `fn` → `batch := u.formBatch(fn)` → `u.handleBatch(ctx, batch)`.
  - `formBatch`: stat each candidate via `os.Stat` (follows symlink); include only while `len < u.config.MaxFilesPerInsert` and `total+size <= u.config.MaxBytesPerInsert.Value()`; stat error → size 0, still included; non-blocking (`select`/`default`), stop at the first empty read.
  - `handleBatch` (replaces `handleFile`, same structure): `defer` `RemoveFromQueue` for EVERY file of the batch; loop { `backoff.Wait` → if `Failing()` ping-gate → `handler(ctx, logger, filenames)` }; on success: `backoff.Success()`, `stat.uploaded += len(survivors)`, `stat.uploadedMetrics += n`, then for each survivor `MarkAsFinished` + `onFinished(base name)`; log start/success with `zap.Int("files", len(filenames))`. Retries reuse the same slice — no re-draining of the queue is allowed inside `handleBatch`.
  - `MarkAsFinished`: `os.ErrNotExist` → Debug log line ("file already gone"), not Error; everything else unchanged.
  - `upload` in both points.go and cached.go, identical skeleton: (1) partition `filenames` with `os.Stat` — vanished ones dropped, survivors returned; (2) one `io.Pipe` + one goroutine calling `u.insertRowBinary(u.query, pipeReader, u.dedupToken(survivors))`; (3) loop over survivors calling the per-file parser (`u.parseAndFilter(fn, out)` / `u.parser(fn, out)`) into the same `bufio.Writer`: `errors.Is(err, fs.ErrNotExist)` → skip file, continue; any other parse error aborts the loop; (4) cached.go creates ONE `newSeries` map per attempt, passes it to every per-file parser call (so a series already emitted by an earlier file of the batch is NOT emitted again — without this a 100-file backlog batch would send each series up to 100×), and calls `u.existsCache.Merge(accumulated, startTime.Unix())` only after both the parse loop and `uploadResult` succeeded; `n` is the sum of per-file counts.
  - Zero survivors: the upload functions close the pipe without opening an INSERT (no request), return `(nil, 0, nil)`; `handleBatch` succeeds the backoff, marks nothing, logs Info "all files in batch vanished".

- [ ] **Step 1: Extend the fake first** (part of `uploader/base_test.go`): add to `fakeClickHouse` a mutex-guarded `records []insertRecord` with `type insertRecord struct { query, token string; body []byte }`, filled in `ServeHTTP` from `r.URL.Query().Get("query")`, `r.URL.Query().Get("insert_deduplication_token")` and the request body (kept raw — the fake must not decode, so cached-format bodies cannot break it); accessor `func (f *fakeClickHouse) snapshot() []insertRecord`. Row counting helper for points-format bodies: `func countRowBinaryRows(t *testing.T, body []byte) int` — write `body` to `t.TempDir()`, loop `helper/RowBinary.NewReader(...)` + `ReadRecord` until error (mirrors how `writeSpoolFile`/`writeFile` produce point files); only points-uploader tests use it, cached-type tests assert via `existsCache`. Extend `newTestBase` with a variadic option `opts ...func(*Config)` (existing 2-arg calls unchanged) so batch tests can set `MaxFilesPerInsert`/`MaxBytesPerInsert`/`InsertDeduplicationToken`. Update the `base.handler` closures in the existing `TestEnqueueDedup` and any other test assignment to the new signature (semantics unchanged).
- [ ] **Step 2: Write failing tests** in `uploader/batch_test.go` (reuse `newTestBase` with the new option, `writeSpoolFile`, symlink pattern from `base_test.go`; row assertions use `countRowBinaryRows(t, rec.body)`):
  - `TestBatchCombinesQueuedFiles`: server up; 3 spool files (`default.100`–`default.102`, one point each via `writeSpoolFile` + symlink); enqueue all three; `base.Start()`. Assert: exactly 1 INSERT (`len(snapshot()) == 1`); its `query` contains `INSERT INTO graphite.points`; `rows == 3`; markers `_default.100..102` exist; `onFinished` called exactly 3× with the three base names; `inQueue` drained.
  - `TestBatchRespectsLimits`: (a) `MaxFilesPerInsert = 2` with 4 files → exactly 2 INSERTs, `rows == 2` each; (b) `MaxBytesPerInsert` = size of ONE spool file (stat it first) with 3 files → exactly 3 INSERTs, `rows == 1` each (only the first file of each batch fits the budget).
  - `TestBatchRetryStableToken`: server down (`up=false`); files `default.10`, `default.11` enqueued, start. Wait until `len(snapshot()) >= 1` (failed attempt). While still down enqueue `default.12`. Sleep 400 ms (>2 backoff periods at the test's 50/200 ms): assert `len(snapshot()) == 1` (ping gate prevents further parsing). Set `up=true`. Eventually exactly 2 INSERTs within 2 s; `records[0].token == records[1].token`, non-empty; `records[1].rows == 2` (frozen set!). Then eventually a 3rd INSERT for `default.12` with a DIFFERENT token, and `_default.12` exists.
  - `TestBatchDropsVanishedFile`: files `default.10`, `default.11`, `default.12`; create `default.11`'s symlink then `os.Remove` its master (pattern from `TestVanishedFileDropped`); server up; enqueue all; start. Assert: 1 INSERT with `rows == 2`; `_default.10` and `_default.12` exist, `_default.11` does not; `onFinished` called exactly 2× (no `default.11`).
  - `TestCachedBatchCommitOnlyAfterSuccess`: `newTestBase` with `TableName: "graphite.tree"`, `NewTree(base)`; server down; file1 = series `test.metric.one`, file2 = `test.metric.one` + `test.metric.two` (shared series across the batch); enqueue; wait `len(snapshot()) >= 1`, assert `u.existsCache.Count() == 0`; set up; eventually exactly 1 successful INSERT and `u.existsCache.Count() >= 2`. Repeat the failure phase before success in a second subtest with `NewSeries` and `NewIndex` (table names per type) asserting the same zero-cache-while-failing behaviour. In every subtest additionally assert that the successful INSERT body contains `test.metric.one` exactly once (`bytes.Count(rec.body, []byte("test.metric.one")) == 1`) — cross-file row dedup.
  - `TestBatchDisabledKeepsOldBehavior`: config `MaxFilesPerInsert = 1`, `InsertDeduplicationToken = &f`; 2 files enqueued; server up. Assert: 2 INSERTs, each `rows == 1`, each `token == ""`; both files marked; `onFinished` 2×.
- [ ] **Step 3:** `GOFLAGS=-mod=vendor go test -race -run 'Batch|Cached' ./uploader/` → FAIL.
- [ ] **Step 4:** Implement per the Interfaces and Behaviour decisions: handler field type, `uploadWorker`/`formBatch`/`handleBatch`, `MarkAsFinished` log level, `insertRowBinary` token parameter, points.go `upload`, cached.go `upload`. Change the cached parsers only as far as the new `parser` signature requires (shared `newSeries` map; no other behaviour change); update their existing tests' call sites. Do NOT touch the queue, the backoff or `carbon/` (no wiring change needed — `uploader.New` is unchanged).
- [ ] **Step 5:** `GOFLAGS=-mod=vendor nice -n 19 go test -race -p 4 ./...` → PASS (existing `write_test.go`, `index_test.go`, `tagged_test.go`, `base_test.go` and the full `carbon/` suite included; no behavioural regressions for single-file uploads).
- [ ] **Step 6:** Commit `feat(uploader): batch spool files into one INSERT with a stable deduplication token`.

---

### Task 3: README — document batching and deduplication

**Files:**
- Modify: `README.md`

**Interfaces:** none.

- [ ] **Step 1:** Document the three keys in the `[upload.graphite]` sample block of the README config listing (commented like the other optional keys, with defaults `100`, `"256m"`, `true` and the note that `max-files-per-insert = 1` disables batching and `insert-deduplication-token = false` disables the token).
- [ ] **Step 2:** Add a short section "## Insert batching and deduplication" (after the "Behaviour when ClickHouse is unavailable" section): why (each INSERT creates a part; ClickHouse best practice is 10k–100k rows and ~1 insert/s per client — cite the ClickHouse best-practices page; a 1 s chunk interval turns an outage into many tiny parts); what the three keys do (batch formation from the queue, input-byte budget, one INSERT per batch, whole-batch retry behind the shared backoff); how the token works (deterministic from uploader + sorted batch file names, hex SHA-256; makes retries after timeouts idempotent) and its prerequisites: **only effective on Replicated*MergeTree tables, or tables with `non_replicated_deduplication_window` set** — on plain MergeTree the setting is ignored; requires a ClickHouse version that knows `insert_deduplication_token` (check `SELECT * FROM system.settings WHERE name = 'insert_deduplication_token'`) — servers that do not know it reject the unknown setting and every INSERT fails, so on such versions set `insert-deduplication-token = false`. Do not state an exact introduction version (unverified). Note the interaction with `[upload.*] timeout` for large batches.
- [ ] **Step 3:** Verify: `GOFLAGS=-mod=vendor go vet ./...`; `GOFLAGS=-mod=vendor nice -n 19 go test -race -p 4 ./...` → PASS; `make`; then `./carbon-clickhouse -config-print-default | grep -E 'max-files-per-insert|max-bytes-per-insert|insert-deduplication-token'` shows all three keys with their defaults under `[upload.graphite]`.
- [ ] **Step 4:** Commit `docs: document insert batching and deduplication`.