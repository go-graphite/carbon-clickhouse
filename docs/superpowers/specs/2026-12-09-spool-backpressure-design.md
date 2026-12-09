# Spool budget and backpressure — design

Date: 2026-12-09
Status: draft for review

## Intent

When ClickHouse is unreachable, carbon-clickhouse must keep working without
manual intervention:

- keep accepting and spooling to its data directory while there is room,
- never fill the disk it lives on (keep a safety margin),
- at the limit, stop accepting new data until the spool has drained (which
  implies ClickHouse is back), so relays fail over to other nodes,
- clean the spool up by itself once uploads succeed again,
- not burn CPU while ClickHouse is down.

## Root causes in the current code (as of 4cedaf4)

1. **Files lost from the upload pipeline.** `Writer` links each finished
   chunk into every `<data>/<table>/` dir via `Link()` (symlink). On ENOSPC the
   symlink creation fails, the error is only logged
   (`writer.go` onFinish goroutine), and nothing retries it. The chunk is never
   uploaded, never gets the `_` "finished" marker, and `Cleanup()` never removes
   it. Only `LinkAll()` at startup repairs this → "restart to recover".
2. **Silent data loss on full disk.** Write errors in `Writer.worker` are
   ignored; `bufio.Writer` keeps its sticky error until the next rotation.
3. **No limit, no feedback.** Nothing measures spool size or free space;
   receivers accept regardless.
4. **CPU burn.**
   - each uploader `ReadDir`+`Lstat`s its whole directory every second,
   - the writer's `cleaner` runs at the chunk interval (default 1 s) and does
     `ReadDir` + `Stat` per table + `EvalSymlinks` per link,
   - failed uploads are retried every second per thread with no backoff and
     re-parse the whole file each time,
   - the TCP/pickle accept loop spins without delay on accept errors (EMFILE).

Note: the uploaders' parsers already stop at the first truncated record and
upload what they read, so truncated files do not poison the queue; no
quarantine is needed.

## Goals

- Configurable spool budget: `data.max-size` (0 = unlimited) and
  `data.min-free` (default `1g`).
- Pause ingestion when `size >= max-size`, `free < min-free`, or a write
  returned ENOSPC/EDQUOT. Resume only when `size <= 90% of max-size` and
  `free >= min-free + 10%` (hysteresis, fixed).
- Paused behaviour per protocol:
  - TCP, pickle: close the listening socket **and** existing connections
    (relays get "connection refused" and fail over); re-bind on resume.
  - Prometheus remote-write, telegraf HTTP: `503` with `Retry-After: 30`.
  - gRPC: `codes.Unavailable`.
  - UDP: drop datagrams, count them.
  - Internal metrics (collector, local endpoint) keep flowing (tiny).
  - In-flight requests/buffers are completed; the margin absorbs them.
- Self-healing spool: the writer re-links unlinked finished chunks on every
  sweep; files are deleted as soon as all uploaders mark them finished.
- Uploaders: event-driven queue (writer notifies on chunk finish), directory
  rescan only every 30 s as a safety net; shared per-uploader exponential
  backoff (1 s → 60 s, jitter); while failing, probe `GET <base-url>/ping`
  before re-parsing a file.
- Accept loops back off on errors (5 ms doubling to 1 s).
- Metrics: `spool.size`, `spool.free`, `spool.accepting`, `spool.pauses`;
  receivers gain `paused` and `rejected`; writer gains `writeErrors`.

## Non-goals

- Changing the on-disk spool format or layout (upgrade must keep existing
  spool dirs working).
- Batching several backlog files per INSERT, `insert_deduplication_token`
  (separate ClickHouse-insert plan).
- Go/dependency upgrades, HTTP body size limits, CI (separate plan, done first).

## Anti-goals

- Flapping: relays must not see open/closed toggling every second.
- Dropping data that is already on disk.
- Deadlocking shutdown while paused.

## Approaches considered

- **A. Harden the existing spool (chosen).** Budget + admission gate +
  backoff around today's file/symlink spool. Moderate change, upgrade
  compatible, each part testable alone.
- B. Replace spool with a segmented WAL with per-uploader offsets. Cleaner,
  but rewrites writer and all 7 uploaders and needs migration.
- Memory-only backlog: rejected, contradicts "fill the disk".

## Decisions (builder's calls, marked)

- Accounting: spool size is tracked incrementally (writer adds the file size
  at rotation, cleanup releases it) and resynced from a directory scan every
  60 s; free space via `unix.Statfs` every 1 s. *(my call: avoids a dir scan
  every second)*
- Hysteresis is fixed at 10 %, not configurable. *(my call, YAGNI)*
- Existing TCP/pickle connections are closed on pause. *(my call: otherwise
  open connections keep filling the spool)*
- If `free < min-free` at startup, the daemon starts paused and logs a
  warning instead of exiting. *(my call)*
