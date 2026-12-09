# ClickHouse insert batching and deduplication — design

Date: 2026-12-09
Status: draft for review

## Intent

After an outage (or a restart with a backlog) the spool holds many small
chunk files — one per chunk-interval, default 1 s. Today each file is sent as
its own `INSERT INTO <table> FORMAT RowBinary`, so the backlog becomes one
data part per second of outage in ClickHouse: thousands of tiny parts,
"too many parts" errors and merge pressure. Two changes fix this without
touching the spool format or the queue machinery:

1. **Backlog batching** — an upload worker that finds more files already
   queued streams several files into ONE INSERT (bounded by a file count and
   a byte budget), so a backlog of N tiny chunks becomes ~N/100 parts instead
   of N.
2. **Idempotent retries** — every INSERT carries an `insert_deduplication_token`
   derived from the batch's file set, so a retry after a timeout ("did the
   server commit it or not?") cannot duplicate data on the target table.

Both are decided by the maintainer; scope is fixed (see Non-goals).

## Findings in the current code (as of 1b1540f)

1. **One file per INSERT.** `Base.handler` uploads a single file
   (`uploader/base.go:37`); `uploadWorker` hands one queue entry to
   `handleFile` (`uploader/base.go:213-222`). All 7 uploader types funnel
   through these two functions: `points`/`points-reverse` use
   `Points.upload` (`uploader/points.go:75-117`), and `tree`/`index`/
   `series`/`series-reverse`/`tagged` share `cached.upload`
   (`uploader/cached.go:63-112`) with a per-type `parser` field
   (`uploader/cached.go:22`). Batching therefore only needs to change `Base`
   plus these two upload functions.
2. **The parsers stream, they do not buffer.** Every parser takes
   `(filename string, out io.Writer)` and writes each record to `out` as it
   reads it: `Points.parseAndFilter` (`uploader/points.go:35-73`),
   `Tree.parseFile` (`uploader/tree.go:31-118`), `Index.parseFile`
   (`uploader/index.go:139-220`), `Tagged.parseFile` (`uploader/tagged.go:217-281`),
   `Series.parseFile` (`uploader/series.go:28-87`). Several files can
   therefore be piped sequentially into one already-open pipe writer with no
   per-file buffering and no parser signature change for the cached types.
3. **No dedup token.** `insertRowBinary` builds the query URL with only the
   `query` parameter (`uploader/base.go:381-391`); the response is fully read
   (`uploader/base.go:416`) so a lost response after a server-side commit is
   indistinguishable from a failure — the current retry re-sends the same
   rows (`uploader/base.go:230-292`).
4. **Cached uploaders commit the new-series cache per file.** `cached.upload`
   merges `newSeries` into `existsCache` only after both parse and insert
   succeeded (`uploader/cached.go:100-109`), but one file at a time. With
   batching this must stay true for the whole batch and must not commit
   partially.
5. **Vanished files are already tolerated, singly.** `RowBinary.NewReader` is
   `os.Open` (`helper/RowBinary/reader.go:201-217`), so a spool file whose
   master was cleaned up surfaces as `fs.ErrNotExist`; `handleFile` drops it
   without a backoff penalty (`uploader/base.go:277-282`, tested by
   `TestVanishedFileDropped`, `uploader/base_test.go:236-277`). In a batch,
   one vanished file must not sink the others. Note `MarkAsFinished` logs
   every rename failure at Error (`uploader/base.go:182-191`), including the
   "already gone" case — noise once batches exist.
6. **Backlog size.** The default chunk interval is 1 s (`carbon/config.go:135-137`);
   one minute of outage is ~60 tiny INSERTs per uploader, one hour ~3600 —
   each one a part.
7. **Config wiring.** `[upload.*]` keys live in `uploader.Config`
   (`uploader/config.go:16-34`); every configured uploader goes through
   `Config.Parse()` in `ReadConfig` (`carbon/config.go:316-320`), which is the
   single place to apply defaults. The default config
   (`DefaultConfigTOML`, `carbon/config.go:222-245`) is rendered by
   `-config-print-default` and round-tripped by `TestConfigCompat`
   (`carbon/config_compat_test.go`).
8. **Uploaded notification is file-based and idempotent.** On success every
   file in the batch is renamed to its `_`-prefixed marker and `onFinished`
   is called with each base name; `Writer.Uploaded` silently does nothing for
   an already-removed file (`writer/cleanup.go:70-90`), so calling it for a
   vanished file is harmless.

## Goals

- **Backlog batching** for every uploader type: when a worker takes a file
  from the queue and more files are already queued, combine up to
  `max-files-per-insert` files (new per-uploader key, default `100`; `1`
  disables batching) and at most `max-bytes-per-insert` of input chunk bytes
  (new key, default `256m`) into ONE INSERT stream. On success every file in
  the batch is marked finished and `onFinished` is called once per file; on
  failure the whole batch retries with the existing shared backoff. Vanished
  files (ErrNotExist) are dropped from the batch without failing the others.
- **Cached uploaders**: the `existsCache` commit happens only after the whole
  batch INSERT succeeded, deduplicating series that appear in more than one
  file of the batch.
- **Idempotent retries**: each INSERT sets the ClickHouse setting
  `insert_deduplication_token` as URL query parameter, derived deterministically
  from the uploader name plus the sorted base names of the batch files
  (hex SHA-256). A failed batch is retried as exactly that batch (same file
  set, same token). New per-uploader key `insert-deduplication-token` (bool,
  default `true`).
- **README**: document the three keys and an "Insert batching and
  deduplication" section citing the ClickHouse best practice (10k–100k rows
  per insert, ~1 insert/s) and the dedup prerequisites.

## Non-goals

- Async inserts (`async_insert`), Native format, schema changes, lz4 v4.
- Any change to the spool format, queue, backoff or ping-probe behaviour
  (spool-backpressure plan); uploaders keep row-oriented INSERT streaming,
  gzip when configured, and the existing shared per-uploader backoff.
- Cross-batch or time-window merging, prefetching, ordering guarantees across
  uploaders, or any ClickHouse server-side change.

## Decisions

- **D1 — Batch at `Base`, not in the parsers.** `Base.handler` becomes
  `func(ctx context.Context, logger *zap.Logger, filenames []string) (survivors []string, n uint64, err error)`
  (survivors = the batch files that were not dropped as vanished) and
  `uploadWorker` forms a batch by non-blocking draining the queue. This is
  the single choke point all 7 types pass through; the per-type parsers keep
  their single-file, per-record streaming signature. *(my call: smallest
  change that covers every type, plus the two upload functions.)*
- **D2 — The upload functions do `os.Stat` on every batch file up-front** and
  drop vanished ones before opening the pipe, so the dedup token is computed
  over the exact survivor set; a per-file parse that still hits
  `fs.ErrNotExist` skips that file and continues. The handler returns the
  survivor list so `Base` marks/notifies only real files. *(my call: keeps
  token, marker files and `onFinished` consistent.)*
- **D3 — Batch composition.** First file always included (even if it alone
  exceeds the byte budget). Additional files only while
  `count < max-files-per-insert` and `total input bytes + next file bytes <=
  max-bytes-per-insert`; file size = `os.Stat` (master size behind the
  symlink). `max-files-per-insert <= 1` disables batching entirely.
  *(my call: an oversized file must not stall the queue forever.)*
- **D4 — Retry = frozen batch.** Once formed, the file set is fixed; retries
  resend exactly that slice with exactly the same token. Files arriving
  during the backoff are picked up as the next batch afterwards. Token =
  hex SHA-256 of `uploaderName + "\n" + sorted(base names) joined by "\n"`.
- **D5 — Cached commit.** `cached.upload` accumulates the per-file
  `newSeries` maps into one map (map semantics deduplicate series that occur
  in several files of the batch) and calls `existsCache.Merge` once, only
  after both the parse loop and the INSERT succeeded. The INSERT stream may
  still contain the same series row twice (once per file that contains it);
  the target tables are versioned Replacing*MergeTree, so duplicate rows are
  merged away server-side. Deduplicating the stream itself would mean
  threading a batch-wide "seen" set through all 5 cached parsers — rejected as
  disproportionate. *(my call, documented; see Risks.)*
- **D6 — `MarkAsFinished` logs `os.ErrNotExist` at Debug, not Error** (a
  vanished file simply is not there). `onFinished` is called for the survivor
  set only; empty batches succeed silently. A worker whose batch turned out
  to be entirely vanished still resets the backoff — harmless, because the
  next live file (event or 30 s rescan) re-establishes it. *(my call.)*
- **D7 — Config keys and defaults** in `uploader.Config`, applied in
  `Config.Parse` (the only construction path through `ReadConfig`):
  - `max-files-per-insert` (int, default `100`; `<= 0` → default),
  - `max-bytes-per-insert` (`config.Size`, default `256m`; `<= 0` → default),
  - `insert-deduplication-token` (`*bool`, default `true`; explicit `false`
    omits the query parameter).
  The `*bool` is needed because BurntSushi/toml cannot distinguish an absent
  bool from `false`. `DefaultConfigTOML` sets all three explicitly so
  `-config-print-default` shows them.
- **D8 — Token placement.** `insertRowBinary` gains a `token string`
  parameter; when non-empty it is set as the URL query parameter
  `insert_deduplication_token` (a per-query ClickHouse setting, so no server
  config needed). The `query` parameter, gzip handling and error handling are
  unchanged. For vanilla MergeTree tables (or any older server) the setting is
  ignored — documented, not an error.

## Approaches considered

- **A. Batch inside `Base` (chosen, D1–D8).** One change covers all uploaders;
  parsers, queue, backoff and spool untouched.
- **B. Push file lists into every parser.** Touches 5 parsers and their
  per-file new-series maps for no gain, since the cached parsers already dedup
  via their own maps and `Base` can accumulate.
- **C. Server-side `async_insert`.** Solves small parts without client change,
  but shifts buffering (and data-loss risk on server crash unless
  `wait_for_async_insert=1`) into the user's ClickHouse; out of scope per the
  maintainer and cannot help with the dedup requirement.
- **D. No dedup, rely on ReplacingMergeTree.** Duplicate rows would be merged
  away, but `graphite.*` tables can also be plain MergeTree/Gauge counters,
  and the maintainer explicitly requires the token.

## Risks

1. **Duplicate series rows across files in one batch stream** (D5) — fine for
   the Replacing*MergeTree schemas carbon-clickhouse ships with; for custom
   plain-MergeTree index tables the same series row may be inserted twice
   (it already can today: once per chunk, since `existsCache` only caches
   after success).
2. **Vanished-file race between attempts**: if attempt 1 was committed
   server-side but the response was lost, and a file vanishes before the
   retry, the retried block content differs from the committed one. With an
   old token ClickHouse rejects it (duplicate block with different data) →
   the batch stays stuck behind the backoff and is logged loudly instead of
   silently duplicating. Deliberate fail-closed choice; manual spool
   intervention resolves it.
3. **Dedup effectiveness is ClickHouse-version- and engine-dependent**: it
   only takes effect on Replicated*MergeTree tables (or tables with
   `non_replicated_deduplication_window` set), and `insert_deduplication_token`
   only exists in recent ClickHouse releases — the exact introduction version
   is not verified here (the maintainers' brief cites ≥ 22.2), so the README
   says "recent ClickHouse versions" and flags it.
4. **Longer single requests**: a 256 MB batch streams under the uploader's
   `timeout` (default 1 m as an http.Client timeout covering the whole
   request). Operators with big backlogs may need to raise `timeout`; big
   batches also delay the first mark-finished of the batch.
5. **Batch retry blocks the worker** for the whole batch (as today's per-file
   retry blocks it for one file); the queue and rescan continue to fan out, so
   `unhandled`/`delay` metrics stay accurate.
6. **Restart replays with the same token** — a bonus: unmarked files requeued
   by the startup rescan produce the same token as their committed attempt, so
   replicated tables dedup them too.