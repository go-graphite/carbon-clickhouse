# Upstream issue and PR triage — design

Date: 2026-12-09
Status: draft for review
Branch: `upstream-triage` (base `a35c9e6`), one PR against `bzed/carbon-clickhouse` `master`.

## Intent

This fork should be able to replace upstream `go-graphite/carbon-clickhouse`.
All open upstream issues and PRs were reviewed on 2026-12-09 against this
fork. Everything that is still a real defect, a bad default or missing
documentation gets fixed here, in one PR with one commit per item, so each
change can be reviewed (and later offered upstream) on its own.

Goals:

- Fix the real defects: the TCP receiver spin (PR #168) and the insert bursts
  at midnight and at cache expiry (#130).
- Make options do what they say, or warn when they are ignored (#150).
- Make the generated defaults match the README (#82), allow switching off the
  internal metrics (#57), fix packaging leftovers (#55).
- Document what users kept asking about (#142, #134, #119, #64/#154, #54).

Non-goals:

- New listener topology (several listeners per protocol, #54): documented
  workaround only.
- Changing the recommended ClickHouse schema in code, or any schema migration.
- `disable-daily-index` for the tagged uploader (needs graphite-clickhouse
  changes).
- Disabling the reverse index (#141), tag table redesign (#131).
- Upstream dependabot PRs #165/#167 (we are already newer), PRs #98/#91
  (stale since 2021).

Anti-goals (a failure even if it "works"):

- A series missing from the daily index for the current day. Every row the
  index/tagged tables get today must still arrive no later than it does now.
- Any change to the on-disk spool format or to the rows written for the
  points tables.
- A behaviour change that a user with an existing config notices as
  breakage. New behaviour is either harmless (pre-written rows, jitter) or
  opt-in.

## Items

Each item below is one commit (item 1 may be the upstream commit plus a
follow-up commit). Order in the PR follows the numbering.

### 1. TCP receiver spins on a line longer than the buffer (upstream PR #168)

Current: `receiver/tcp.go` `HandleConnection` reads into
`buffer.Body[buffer.Used:]`. When the 256 KB buffer is full and contains no
`\n`, `chunkSize` is 0, the buffer is never handed off, and the next
`conn.Read` gets an empty slice and returns `0, nil` at once: the goroutine
spins on one core forever. One client can trigger it.

Decision: take Artyom Antonov's fix from PR #168 (8 commits on
`mchrome/carbon-clickhouse` branch `fix/tcp-reciever-infinite-cycle`, head
`b7793bd`), squashed into one commit that keeps him as author. It drops the
oversized line, keeps whatever follows its `\n`, counts it in a new
`bufferExceededDropped` stat and logs a warning. Then adapt on top in our own
commit only where it conflicts with this fork (gated listeners, stats list,
tests).

Checked: the pickle receiver is not affected — `framing` enforces
`MaxFrameSize` and closes the connection on an oversized frame.

### 2. Insert bursts at midnight and at cache expiry (#130)

How it works today: the `index` and `tagged` uploaders keep a cache
(`existsCache`, `uploader/cmap.go`) of keys `"<days>:<series>"`, where `days`
is the day of the point's own timestamp (`reader.Days()`, computed with
`RowBinary.TimestampToDays`, which is local-midnight by default or UTC with
`data.utc-date`). A series is written only when its key is not cached. The
cache value is the insert time; `ExpireWorker` drops entries older than
`cache-ttl`, checked every minute.

Three separate causes of bursts:

**2a. `disable-daily-index` still rewrites everything at midnight.** With
`disable-daily-index = true` the index uploader writes only tree rows (fixed
`treeDate`), but the cache key still contains `days`. At midnight every series
misses the cache and its tree rows are written again. This is what the #130
reporter (who had `disable-daily-index = true`) saw.
Fix: when `DisableDailyIndex` is set, the index cache key uses `treeDate`
instead of `days`, so the key no longer changes at midnight.

**2b. The day change (daily index on).** At the day boundary every active
series needs rows for the new day, and all of them arrive within the first
upload cycles. This is needed data; the problem is only that it all comes at
once.
Fix: pre-write tomorrow during the last part of today (option A, chosen over
delaying after midnight, which would leave series missing from today's index,
and over doing nothing). New per-uploader option for `index` and `tagged`:

```toml
# Spread the daily index rows for the next day over this window before the
# day boundary, instead of writing all of them at midnight. "0" disables.
daily-prewrite = "1h"
```

Mechanism, per point processed by the uploader's parser:

- Each series gets a fixed fraction `f` in `[0, 1)` from a hash of its name
  (independent of the cache hash setting).
- If `TimestampToDays(ts + f * window) > days` (where `ts` is the point's
  timestamp and `days` its day), the series is due for tomorrow: if
  `"<days+1>:<series>"` is not cached, also emit its rows with
  `Date = days + 1` and put that key in the batch's `newSeries`, exactly like
  a normal row.
- Using `TimestampToDays` keeps the boundary identical to the one the Date
  column uses (local or UTC, DST included). Series are spread evenly over the
  window by `f`; each series is pre-written on its first point after its slot.
- At midnight the new day's keys are already cached, so only series not seen
  in the window (new or rare series) are written then.

Cost accepted: a series that stops reporting inside the window appears in
tomorrow's daily index without data; a find restricted to tomorrow returns it
as an empty series.

Guard: only pre-write when the point is current — skip if `ts` is more than
`window` older than now, so backfilled old data does not create rows for days
that have long passed. (The exact cut-off is the builder's call within that
intent.)

Pre-writing emits the same full set of rows for the series that a cache miss
on the new day would emit today (for `index` that includes its tree rows,
since one cache key covers all of a series' rows).

Applies to `index` only when the daily index is enabled, and always to
`tagged`. Not to `tree` (fixed date) or points.

Default `1h`: the only visible effect is rows for tomorrow appearing up to an
hour early, which is harmless, and it fixes the burst for existing configs
without a config change. (My call — reviewer may prefer default off.)

**2c. Cache expiry bursts.** Everything cached at startup (or at midnight)
gets the same insert time and so expires in the same minute, `cache-ttl`
later, and is written again at once.
Fix: jitter the expiry per key, deterministically from the key's hash, spread
over the last 10% of `cache-ttl` (12h TTL → expiry spread over ~72 min). No
new option. Implementation choice (store a jittered timestamp on insert, or
apply the jitter in `Expire`) is the builder's; it must not add a full-cache
hash pass every minute if avoidable.

Tests: unit tests for the key with `disable-daily-index`; for pre-write (a
point inside the window emits both days' rows once per series, outside the
window only today's, a backfilled point never pre-writes, boundary follows
`TimestampToDays` in both local and UTC mode); for jitter (entries inserted
together expire spread over the expected range, none before
`0.9 * ttl`, all by `ttl` plus the one-minute check interval).

### 3. `zero-timestamp` ignored for tagged (#150)

Current: tagged always writes `Version = now()` (`uploader/tagged.go`).
Fix: honour `zero-timestamp = true` for `tagged` by writing `Version = 0`.
Rows for the same `(Tag1, Path, Date)` are identical apart from `Version`, so
`ReplacingMergeTree(Version)` keeping any one of them is correct.

Plus: a startup warning (not an error) for any upload option set explicitly in
the config on an uploader type that ignores it. Known table, to be confirmed
by the builder against the code:

| option | used by |
|---|---|
| `zero-timestamp` | points, points-reverse, tagged (after this change) |
| `disable-daily-index` | index |
| `daily-prewrite` | index, tagged |
| `cache-ttl` | index, tagged, tree |
| `date` (tree date) | tree, index |
| `hash` | index, tagged |
| `ignored-tagged-metrics` | tagged |
| `ignored-patterns` | points, points-reverse |

"Set" means the option has a non-zero value after parsing (true, non-empty,
non-nil), the rule `NewUploader` already uses for `ignored-patterns` and
`ignored-tagged-metrics`; the new checks extend that existing code instead of
plumbing TOML metadata. `daily-prewrite` gets its `1h` default only for
`index`/`tagged`, so it never warns unless a user sets it elsewhere.
(Changed during planning from "present in the TOML": same intent, reuses the
existing pattern.)

Also fix in passing: the row-size estimate in `Tagged.parseName` counts
`Version` as 2 bytes (`SIZE_INT16`); it is written as UInt32. Use
`SIZE_INT32`. (No overflow today — the other margins cover it.)

### 4. Turn off internal metrics (#57)

New value `metric-endpoint = "none"` in `[common]`: the collector does not
start sending; stats are not collected. Validated in `carbon/app.go` and
`carbon/collector.go` next to `"local"`. README comment for the option lists
it.

### 5. Default config uses `graphite_index` (#82)

`DefaultConfigTOML` (`carbon/config.go`) generates an uploader
`graphite_tree` of type `tree`; the README recommends the index table. Change
the generated default to `[upload.graphite_index]`, `type = "index"`,
`table = "graphite_index"`, same other settings. README config example and
any test fixture of the default output follow. Existing configs are not
affected (this is only the printed default).

### 6. SIGUSR1 / cache reset (#142)

`SIGUSR1` already clears all uploader caches (`App.Reset`). Fix the log line
in `App.Reset` that says "HUP received" (it is SIGUSR1), and document in the
README: SIGUSR1 clears the index/tagged/tree caches so that every series is
written again on its next point — use it after deleting rows from the index
or tagged tables. SIGHUP stays ignored.

### 7. Packaging (#55)

systemd unit (`deploy/root/usr/lib/systemd/system/carbon-clickhouse.service`
or wherever it lives in `deploy/`): add `LimitNOFILE=1048576` and point
`Documentation=` at this fork's repository URL instead of
`lomik/carbon-clickhouse`. (Go already raises the soft limit to the hard
limit; this raises the hard limit for hosts with many client connections.)

### 8. README documentation

New or extended sections:

- **Recommended table schema** (#64, upstream PR #154): codecs for the points
  table (`Path` ZSTD(3), `Value` Gorilla, `Time`/`Date`/`Timestamp`
  DoubleDelta), `zero-timestamp = true` and why `Timestamp` exists
  (GraphiteMergeTree version column), monthly partitions for index/tagged.
  Marked as recommendations with the trade-offs, not as the new default.
- **Distributed / sharded setups** (#119): local replicated tables written by
  carbon-clickhouse, a `Distributed` table for graphite-clickhouse reads,
  `rollup-auto-table` pointing at the local table (example from the issue).
- **Log rotation** (#134): zapwriter reopens the log file when it is moved;
  example logrotate config without `copytruncate`.
- **Several listeners per protocol** (#54): not supported; put haproxy (or
  similar) in front.
- **Daily index, cache-ttl and the day boundary** (#130): what the caches do,
  when rows are written again, `daily-prewrite`, the expiry jitter,
  `disable-daily-index`, SIGUSR1.

## Constraints

- Go 1.26 toolchain, vendored modules (`vendor/`), existing CI.
- Tests run with at most half the cores (`-p`/`GOMAXPROCS` limits) and temp
  dirs in `/tmp`.
- Spool format and points rows unchanged.
- Commit messages in the existing `type(scope): summary` style.

## Left to the builder

- The exact pre-write cut-off for "point is current" (item 2b).
- Where the jitter is applied (item 2c).
- Hash function for the pre-write fraction (any cheap stable hash).
- How the ignored-option warning is plumbed (needs TOML metadata from
  `ReadConfig`).
- Wording and placement of README sections.
