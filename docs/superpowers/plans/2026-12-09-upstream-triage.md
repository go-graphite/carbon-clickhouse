# Upstream Triage Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Fix every still-relevant open upstream issue/PR of go-graphite/carbon-clickhouse in this fork, in one PR with one commit per item.

**Architecture:** Small independent changes in `receiver/`, `uploader/`, `carbon/`, `deploy/` and `README.md`. The only new mechanism is the daily pre-write (`uploader/prewrite.go`) used by the `index` and `tagged` parsers, plus per-key expiry jitter in `CMap.Merge`.

**Tech Stack:** Go 1.26, vendored modules, BurntSushi TOML, zap/zapwriter.

**Spec:** `docs/superpowers/specs/2026-12-09-upstream-triage-design.md`

## Global Constraints

- Branch `upstream-triage` (already created, spec committed); never commit on `master`.
- One commit per task, message style `type(scope): summary`, ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>` (task 1's squash commit keeps Artyom Antonov as author).
- Spool format and the rows written for points tables must not change.
- No series may reach the current day's daily index later than it does today.
- Tests: `go test -p 4 ./...` (never all cores); temp files only via `t.TempDir()`/`/tmp`.
- `gofmt -l . | grep -v vendor` must be empty and `go vet ./...` clean before each commit.
- `daily-prewrite` default `"1h"` for `index` and `tagged` only; `"0"` disables; values `< 0` or `>= 24h` are a config error.
- Expiry jitter: spread over the last 10% of `cache-ttl`, no option.
- `metric-endpoint = "none"` disables internal metrics.
- systemd: `LimitNOFILE=1048576`, `Documentation=https://github.com/bzed/carbon-clickhouse`.

## Review Focus

1. A client sends an oversized TCP line and closes the connection before any `\n` — the handler must return (no spin, no panic), count the drop, and not forward the partial line. (Task 1, `TestTCPLongLineThenEOF`.)
2. `daily-prewrite` set to a negative value or `>= 24h` — startup must fail with a clear config error, not silently pre-write every point. (Task 4, `TestDailyPrewriteValidation`.)
3. `hash = "city64"` together with pre-write — cache keys for both days must use the hashed name, the slot must use the original name, and each day's rows must be emitted once. (Task 4, `TestIndexPrewriteWithHash`.)
4. An upload attempt that fails after pre-writing — the retry must emit the pre-written rows again (nothing committed to the cache on failure) and exactly once per attempt. (Task 4, `TestIndexPrewriteRetryReemits`.)
5. Default `daily-prewrite` must never trigger the ignored-option warning, and an explicit `daily-prewrite` on `points` must. (Task 5, cases in `TestIgnoredOptions`.)

---

### Task 1: TCP receiver drops lines longer than the buffer (upstream PR #168)

**Files:**
- Modify: `receiver/tcp.go` (`HandleConnection`, `Stat`), `receiver/base.go` (stat struct, `SendStat`)
- Test: `receiver/tcp_test.go`

**Interfaces:**
- Produces: stat counter `bufferExceededDropped` reported by the TCP receiver's `Stat`.

- [ ] **Step 1: Import the upstream fix as one commit by its author**

```bash
git fetch https://github.com/mchrome/carbon-clickhouse fix/tcp-reciever-infinite-cycle
git merge --squash FETCH_HEAD   # resolve conflicts keeping this fork's gated listener code
git commit --author="Artyom Antonov <artyom2800@yandex.ru>" \
  -m "fix(receiver/tcp): drop messages exceeding the buffer instead of spinning (upstream #168)"
```
Expected: one commit; `git show --stat HEAD` touches only `receiver/base.go`, `receiver/tcp.go`, `receiver/tcp_test.go`.

- [ ] **Step 2: Run the imported test**

Run: `go test -race -timeout 60s -run 'TestTCP' ./receiver/`
Expected: PASS (before the fix this hung; if it fails, fix conflicts in a follow-up commit of ours, not by amending the author's commit).

- [ ] **Step 3: Add `TestTCPLongLineThenEOF` (Review Focus 1)**

Send 300 KB without `\n`, close the write side. Assert within 5 s: the connection handler finished (active connections stat back to 0), `bufferExceededDropped` (or the PR's equivalent counter) is 1, and nothing was written to `writeChan`. Then a second connection sending `a.b 1 <now>\n` still delivers that point.

- [ ] **Step 4: Run, fix if needed, verify pass**

Run: `go test -race -timeout 60s -run 'TestTCP' ./receiver/`
Expected: PASS. If the drain loop does not stop on EOF, fix it in `HandleConnection`.

- [ ] **Step 5: Commit** (`test(receiver/tcp): oversized line followed by EOF` plus any fix). The pickle receiver needs no change (frame size limit closes the connection); say so in the commit body.

---

### Task 2: `disable-daily-index` key does not change at midnight (#130, 2a)

**Files:**
- Modify: `uploader/index.go` (`parseFile`)
- Test: `uploader/index_test.go` (`TestIndexParseFileDedupNoDaily`)

**Interfaces:**
- Produces: index cache key is `"<treeDate>:<hash(name)>"` when `DisableDailyIndex`, else `"<days>:<hash(name)>"` as today.

- [ ] **Step 1: Update `TestIndexParseFileDedupNoDaily` expectations**

Remove the two rows under `// next day` from `wantIndexRecords` (and the TODO), and set
```go
cacheMap := map[string]bool{
	"42:carbon.agents.carbon-clickhouse.tcp.receiver.errors": true,
	"42:carbon.agents.carbon-clickhouse.writer.writtenBytes": true,
}
```
Adjust the expected `n` to the number of distinct series (2).

- [ ] **Step 2: Run to verify it fails**

Run: `go test -run TestIndexParseFileDedupNoDaily ./uploader/`
Expected: FAIL (next-day tree rows still emitted, keys start with `18049:`).

- [ ] **Step 3: In `Index.parseFile`, use `treeDate` instead of `reader.Days()` in the key when `u.config.DisableDailyIndex`.**

- [ ] **Step 4: Run all index tests**

Run: `go test -run 'TestIndex' ./uploader/`
Expected: PASS.

- [ ] **Step 5: Commit** `fix(uploader/index): stable cache key with disable-daily-index`

---

### Task 3: Jitter cache expiry (#130, 2c)

**Files:**
- Modify: `uploader/cmap.go` (`Merge`), `uploader/cached.go` (call site, line ~163)
- Test: `uploader/cmap_test.go` (create)

**Interfaces:**
- Produces: `func (m CMap) Merge(keys map[string]bool, value int64, spread int64)` — stores `value - int64(fnv32(key) % uint32(spread))` for `spread > 0`, `value` otherwise.

- [ ] **Step 1: Write `TestCMapMergeSpread`**

```go
m := NewCMap()
keys := map[string]bool{}
for i := 0; i < 2000; i++ { keys[fmt.Sprintf("19000:a.b.c%d", i)] = true }
m.Merge(keys, 1_000_000, 600)
// every stored value in (1_000_000-600, 1_000_000]; min < 1_000_000-500; max > 1_000_000-100
m2 := NewCMap(); m2.Merge(keys, 1_000_000, 0) // all exactly 1_000_000
```
Read values through the shards (`m.GetShard(k).items[k]`).

- [ ] **Step 2: Run to verify it fails**

Run: `go test -run TestCMapMergeSpread ./uploader/`
Expected: FAIL to compile (Merge takes 2 args).

- [ ] **Step 3: Implement the new `Merge`; in `cached.upload` pass `int64(u.config.CacheTTL.Value() / time.Second / 10)`.**

- [ ] **Step 4: Run** `go test -p 4 ./uploader/` — Expected: PASS.

- [ ] **Step 5: Commit** `fix(uploader): spread cache expiry over the last 10% of cache-ttl`

---

### Task 4: Pre-write the next day's index/tagged rows (#130, 2b)

**Files:**
- Create: `uploader/prewrite.go`, `uploader/prewrite_test.go`
- Modify: `uploader/config.go` (field, default, validation), `uploader/cached.go` (clock), `uploader/index.go`, `uploader/tagged.go`
- Test: `uploader/config_test.go`, `uploader/index_test.go`, `uploader/tagged_test.go`

**Interfaces:**
- Consumes: Task 2's key rule.
- Produces:
  - `Config.DailyPrewrite *config.Duration` `toml:"daily-prewrite"`; `Parse()` sets it to 1h when nil and `Type` is `index` or `tagged`; returns error `daily-prewrite must be >= 0 and < 24h` otherwise-invalid.
  - `cached.now func() time.Time` (set to `time.Now` in `newCached`).
  - `func prewriteFraction(name string) float64` — stable, in `[0,1)` (FNV-64a of name / 2^64).
  - `func prewriteDue(name string, ts uint32, days uint16, window time.Duration, now time.Time) bool`

```go
// prewriteDue: false if window <= 0 or int64(ts) < now.Unix()-int64(window/time.Second);
// otherwise true iff RowBinary.TimestampToDays(ts+uint32(prewriteFraction(name)*window.Seconds())) > days.
```

- [ ] **Step 1: Write `uploader/prewrite_test.go`**

  - `TestPrewriteFraction`: same name → same value; 10 000 names all in `[0,1)`; mean within 0.45–0.55.
  - `TestPrewriteDue`, run twice (sub-tests `utc` with `RowBinary.SetUTCDate()`, `local` with `RowBinary.SetDefaultDate()`; `t.Cleanup(RowBinary.SetDefaultDate)`). Find `boundary` = first ts with `TimestampToDays(ts) > TimestampToDays(base)` by scanning from `base := uint32(time.Now().Unix())`. For a fixed name with `off := uint32(prewriteFraction(name)*3600)`, `now := time.Unix(int64(boundary)-60, 0)`: due at `boundary-off`, not due at `boundary-off-1`, never due at `boundary-3601`, not due with window 0, not due for `ts = now-2h` (backfill) even if inside its slot of a past day.
- [ ] **Step 2: Write config tests** in `uploader/config_test.go`: `TestDailyPrewriteDefault` (index and tagged → 1h; points → nil) and `TestDailyPrewriteValidation` (`-1s`, `24h`, `25h` → error; `0` and `23h` → ok). (Review Focus 2)
- [ ] **Step 3: Write parser tests** (set `u.now` to a fixed time 30 min before a boundary, `RowBinary.SetUTCDate()` with cleanup, points timestamped at that time; `DailyPrewrite: &config.Duration{Duration: time.Hour}`):
  - `TestIndexPrewrite`: a series whose slot has passed gets daily rows for `days` and `days+1` (plus tree rows for both calls, as a cache miss would) and both keys in `newSeries`; a series whose slot has not passed gets only `days`; a second `parseFile` with both keys cached emits nothing; with `DisableDailyIndex` no `days+1` rows.
  - `TestIndexPrewriteWithHash` (Review Focus 3): same with `Hash: "city64"` (call `cfg.Parse()` to set `hashFunc`), keys are `"<days>:<city64(name)>"` and `"<days+1>:<city64(name)>"`.
  - `TestIndexPrewriteRetryReemits` (Review Focus 4): two `parseFile` calls with fresh `newSeries` and nothing merged into `existsCache` emit identical output, each containing the `days+1` rows exactly once.
  - `TestTaggedPrewrite`: tagged rows with `Date = days+1` for a due series, key `"<days+1>:<name>"`.
- [ ] **Step 4: Run to verify failures**

Run: `go test -run 'Prewrite' ./uploader/`
Expected: FAIL to compile (`prewriteDue`, `DailyPrewrite`, `u.now` undefined).

- [ ] **Step 5: Implement** `prewrite.go`, config field/default/validation, `cached.now`, and in both parsers: after handling the point's own day, if `prewriteDue(nameStr, reader.Timestamp(), days, u.config.DailyPrewrite.Value(), u.now())` (index: only when daily index enabled) build the `days+1` key, skip if in `existsCache` or `newSeries`, otherwise emit via the existing `parseName` with `days+1`, add the key to `newSeries`, `n++`.
- [ ] **Step 6: Run** `go test -p 4 ./uploader/` — Expected: PASS (existing tests use 2019 timestamps, so the backfill guard keeps their output unchanged).
- [ ] **Step 7: Commit** `feat(uploader): pre-write next day's index and tagged rows (daily-prewrite)`

---

### Task 5: Tagged `zero-timestamp`, ignored-option warnings, size estimate (#150)

**Files:**
- Modify: `uploader/tagged.go` (`parseFile` version, `parseName` size), `uploader/uploader.go` (warnings)
- Test: `uploader/tagged_test.go`, `uploader/config_test.go`

**Interfaces:**
- Produces: `func ignoredOptions(c *Config) []string` in `uploader/uploader.go` — option names that are set but unused by `c.Type`, sorted. "Set": bool true, non-empty string/slice, non-nil `*config.Duration`.

| option | used by |
|---|---|
| `zero-timestamp` | points, points-reverse, tagged |
| `disable-daily-index` | index |
| `daily-prewrite` | index, tagged |
| `cache-ttl` | index, tagged, tree, series, series-reverse |
| `hash` | index, tagged |
| `date` | tree, index |
| `ignored-patterns` | points, points-reverse |
| `ignored-tagged-metrics` | tagged |

(Confirm `series`/`hash` against the code before finalizing; adjust the table, not the rule.)

- [ ] **Step 1: Tests**
  - `TestTaggedZeroTimestamp`: `parseFile` with `ZeroTimestamp: true` → every row's trailing UInt32 `Version` is 0; with false → equals the parse time (between start/end like existing tests).
  - `TestIgnoredOptions`: `{Type:"index", ZeroTimestamp:true}` → `["zero-timestamp"]`; `{Type:"points", Hash:"city64", DailyPrewrite:&1h}` → `["daily-prewrite","hash"]`; a parsed `{Type:"index"}` and `{Type:"tagged"}` (default prewrite set) → empty; `{Type:"tagged", ZeroTimestamp:true}` → empty.
- [ ] **Step 2: Run** `go test -run 'TestTaggedZeroTimestamp|TestIgnoredOptions' ./uploader/` — Expected: FAIL.
- [ ] **Step 3: Implement**: in `Tagged.parseFile` `version := 0` when `u.config.ZeroTimestamp`; replace the two existing ad-hoc warnings in `NewUploader` with one `logger.Warn("options ignored by this uploader type", zap.String("type", c.Type), zap.Strings("options", ignored))` when non-empty; in `Tagged.parseName` use `RowBinary.SIZE_INT32` for the version in both size sums.
- [ ] **Step 4: Run** `go test -p 4 ./uploader/` — Expected: PASS.
- [ ] **Step 5: Commit** `feat(uploader): honour zero-timestamp for tagged; warn on ignored options`

---

### Task 6: `metric-endpoint = "none"` (#57)

**Files:**
- Modify: `carbon/config.go` (const `MetricEndpointNone = "none"`), `carbon/app.go` (validation ~line 84, collector creation ~line 452)
- Test: `carbon/app_metrics_test.go` (create; reuse the httptest/config pattern of `carbon/app_spool_test.go`)

- [ ] **Step 1: Test `TestAppMetricEndpointNone`**: config with `[common] metric-endpoint = "none"`, `app.ParseConfig(true)` returns nil, `app.Start()` succeeds, `app.Collector == nil`; `app.Stop()`. Second case `metric-endpoint = "local"` → `app.Collector != nil`.
- [ ] **Step 2: Run** `go test -run TestAppMetricEndpointNone ./carbon/` — Expected: FAIL (`unsupported` scheme error).
- [ ] **Step 3: Implement**: accept `"none"` in validation; skip `NewCollector` when it is `"none"`; `App.Stop` already handles a nil collector.
- [ ] **Step 4: Run** `go test -p 4 ./carbon/` — Expected: PASS.
- [ ] **Step 5: Commit** `feat(carbon): metric-endpoint = "none" disables internal metrics`

---

### Task 7: Default config prints `graphite_index` (#82)

**Files:**
- Modify: `carbon/config.go` (`DefaultConfigTOML`, ~line 237)
- Test: `carbon/config_compat_test.go` (line ~102 loop over uploader names)

- [ ] **Step 1: Change the test** to expect uploaders `graphite` and `graphite_index`, and assert `graphite_index` has `Type == "index"` and `TableName == "graphite_index"`.
- [ ] **Step 2: Run** `go test -run TestConfigCompat ./carbon/` — Expected: FAIL.
- [ ] **Step 3: Implement**: rename the map key and table, `Type: "index"`; all other fields stay as they are (`CacheTTL` 12h, `Date: ""`, threads, URL, batching, dedup token).
- [ ] **Step 4: Run** `go test -p 4 ./carbon/ && go run . -config-print-default | grep -A3 'upload.graphite_index'` — Expected: PASS and `type = "index"` printed.
- [ ] **Step 5: Commit** `fix(config): default config uses the index table like the README`

---

### Task 8: SIGUSR1 log line and systemd unit (#142, #55)

**Files:**
- Modify: `carbon/app.go` (`Reset`, ~line 462), `deploy/root/usr/lib/systemd/system/carbon-clickhouse.service`

- [ ] **Step 1:** In `App.Reset`, change `logger.Info("HUP received")` to `logger.Info("resetting uploader caches")`.
- [ ] **Step 2:** In the unit: `Documentation=https://github.com/bzed/carbon-clickhouse`, add `LimitNOFILE=1048576` under `[Service]`.
- [ ] **Step 3: Verify** `systemd-analyze verify deploy/root/usr/lib/systemd/system/carbon-clickhouse.service 2>&1 | grep -v 'carbon-clickhouse: Command' ; go build ./...` — Expected: no unit syntax errors (a missing binary warning is fine), build OK.
- [ ] **Step 4: Commit** `chore: fix SIGUSR1 log message; systemd LimitNOFILE and docs URL`

---

### Task 9: README documentation (#130, #142, #134, #119, #64/#154, #54, #57)

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Config reference** (in the existing commented config block): `metric-endpoint` lists `"none"`; `zero-timestamp` comment says points, points-reverse and tagged; add `daily-prewrite = "1h"` to the index and tagged examples with a comment; default example uses `[upload.graphite_index]` (already does — check).
- [ ] **Step 2: New sections** after "Insert batching and deduplication":
  - "Daily index, caches and the day boundary": what `cache-ttl` caches, rows written again at the day change and on expiry, `daily-prewrite` (and its trade-off: a series that stops in the window shows in tomorrow's index without data), expiry jitter (last 10% of `cache-ttl`), `disable-daily-index` (index only), `utc-date`.
  - "Signals": SIGUSR1 clears index/tagged/tree caches (use after deleting index/tagged rows); SIGHUP ignored; SIGTERM/SIGINT stop.
  - "Recommended table schema": the points table with `Path String CODEC(ZSTD(3))`, `Value Float64 CODEC(Gorilla, LZ4)`, `Time`/`Date`/`Timestamp` `CODEC(DoubleDelta, LZ4)`, `PARTITION BY toYYYYMMDD(Date)` or monthly, why `Timestamp` is the GraphiteMergeTree version column and `zero-timestamp = true` compresses it away; `toYYYYMM(Date)` partitions for index/tagged. Marked as recommendations, measure on your data.
  - "Sharded / distributed setups": local `ReplicatedGraphiteMergeTree` tables written by carbon-clickhouse, `Distributed` table for reads, graphite-clickhouse `rollup-auto-table` pointing at the local table (example from upstream issue #119).
  - "Log rotation": zapwriter reopens the file when it is moved; logrotate without `copytruncate` (the shipped `deploy/root/etc/logrotate.d/carbon-clickhouse` — check and reference it).
  - "Several listeners per protocol": not supported; put haproxy in front.
- [ ] **Step 3: Verify** every config key mentioned exists: `grep -o 'toml:"[a-z-]*"' -r uploader carbon | sort -u` covers each key named in the new text.
- [ ] **Step 4: Commit** `docs: daily index and caches, signals, schema, sharding, log rotation`

---

### Task 10: Final verification and PR

- [ ] **Step 1:** `gofmt -l $(git ls-files '*.go' | grep -v ^vendor/)` empty; `go vet ./...` clean; `go test -race -p 4 ./...` PASS.
- [ ] **Step 2:** `git --no-pager log --oneline master..` shows the spec/plan commits plus one commit per task.
- [ ] **Step 3:** Push `upstream-triage` and open a PR against `bzed/carbon-clickhouse` `master` titled `Upstream issue/PR triage`, body listing each upstream issue/PR and the commit that handles it, plus which upstream items need no change and why (from the spec), ending with the attribution line.
