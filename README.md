[![CI](https://github.com/bzed/carbon-clickhouse/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/bzed/carbon-clickhouse/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/github/license/bzed/carbon-clickhouse)](LICENSE)

# carbon-clickhouse
Graphite metrics receiver with ClickHouse as storage

## Production status
Last releases are stable and ready for production use

## TL;DR
[Preconfigured docker-compose](https://github.com/lomik/graphite-clickhouse-tldr)

### Docker
Docker images are available on [packages](https://github.com/lomik/carbon-clickhouse/pkgs/container/carbon-clickhouse) page.

## Build

Required golang 1.23+

```sh
# build binary
git clone https://github.com/lomik/carbon-clickhouse.git
cd carbon-clickhouse
make
```

## ClickHouse configuration

1. Add `graphite_rollup` section to config.xml. Sample [here](https://github.com/lomik/graphite-clickhouse-tldr/blob/master/rollup.xml). You can use [carbon-schema-to-clickhouse](https://github.com/bzed/carbon-schema-to-clickhouse) for generate rollup xml from graphite [storage-schemas.conf](http://graphite.readthedocs.io/en/latest/config-carbon.html#storage-schemas-conf).

2. Create tables.

```sql
CREATE TABLE graphite (
  Path String,
  Value Float64,
  Time UInt32,
  Date Date,
  Timestamp UInt32
) ENGINE = GraphiteMergeTree('graphite_rollup')
PARTITION BY toYYYYMM(Date)
ORDER BY (Path, Time);

-- optional table for faster metric search
CREATE TABLE graphite_index (
  Date Date,
  Level UInt32,
  Path String,
  Version UInt32
) ENGINE = ReplacingMergeTree(Version)
PARTITION BY toYYYYMM(Date)
ORDER BY (Level, Path, Date);

-- optional table for storing Graphite tags
CREATE TABLE graphite_tagged (
  Date Date,
  Tag1 String,
  Path String,
  Tags Array(String),
  Version UInt32
) ENGINE = ReplacingMergeTree(Version)
PARTITION BY toYYYYMM(Date)
ORDER BY (Tag1, Path, Date);
```

[GraphiteMergeTree documentation](https://clickhouse.tech/docs/en/engines/table-engines/mergetree-family/graphitemergetree/)

You can create Replicated tables. See [ClickHouse documentation](https://clickhouse.tech/docs/en/engines/table-engines/mergetree-family/replication/)

## Configuration
```
$ carbon-clickhouse -help
Usage of carbon-clickhouse:
  -check-config=false: Check config and exit
  -config="": Filename of config
  -config-print-default=false: Print default config
  -version=false: Print version
```

Date are broken by default (not always in UTC), but this used from start of project, and can produce some bugs.  
Change to UTC requires points/index/tags tables rebuild (Date recalc to true UTC) or queries with wide Date range.  
Set `data.utc-date = true` for this.  
Without UTC date is required to run carbon-clickhouse and graphite-clickhouse in one timezone.

```toml
[common]
# Prefix for store all internal carbon-clickhouse graphs. Supported macroses: {host}
metric-prefix = "carbon.agents.{host}"
# Endpoint for store internal carbon metrics. Valid values: "" or "local", "tcp://host:port", "udp://host:port"
metric-endpoint = "local"
# Set to false to disable internal metrics entirely (collector is not started)
enabled = true
# Interval of storing internal metrics. Like CARBON_METRIC_INTERVAL
metric-interval = "1m0s"
# GOMAXPROCS
max-cpu = 1

[logging]
# "stderr", "stdout" can be used as file name
file = "/var/log/carbon-clickhouse/carbon-clickhouse.log"
# Logging error level. Valid values: "debug", "info", "warn" "error"
level = "info"

[data]
# Folder for buffering received data
path = "/data/carbon-clickhouse/"
# Rotate (and upload) file iniciated on size and interval
# Rotate (and upload) file size (in bytes, also k, m and g units can be used)
# chunk-max-size = '512m'
chunk-max-size = 0
# Rotate (and upload) file interval
# Minimize chunk-interval for minimize lag between point receive and store
chunk-interval = "1s"
# Auto-increase chunk interval if the number of unprocessed files is grown
# Sample, set chunk interval to 10 if unhandled files count >= 5 and set to 60s if unhandled files count >= 20:
# chunk-auto-interval = "5:10s,20:60s"
chunk-auto-interval = ""

# Spool budget: while ClickHouse is unavailable, received data is buffered in
# the data directory. These options stop ingestion at a configured limit so
# the disk never fills up; see "Behaviour when ClickHouse is unavailable".
# Maximum total size of the spool in bytes (also k, m and g units can be used), 0 = unlimited
max-size = 0
# Pause ingestion while free disk space is below this value (also k, m and g units can be used)
min-free = "1g"

# Compression algorithm to use when storing temporary files.
# Might be useful to reduce space usage when Clickhouse is unavailable for an extended period of time.
# Currently supported: none, lz4
compression = "none"

# Compression level to use.
# For "lz4" 0 means use normal LZ4, >=1 uses LZ4HC-class levels 1-9 of the lz4 v4 family
# (the higher - the better compression, but slower); values out of range are clamped.
compression-level = 0

# Date are broken by default (not always in UTC)
#utc-date = false

[upload.graphite]
type = "points"
table = "graphite"
threads = 1
url = "http://localhost:8123/"
# compress-data enables gzip compression while sending to clickhouse
compress-data = true
timeout = "1m0s"
# save zero value to Timestamp column (for points, points-reverse and tagged tables)
zero-timestamp = false
# Combine spool files that are already queued into one INSERT, so a backlog
# becomes few large INSERTs instead of many tiny parts (default 100;
# max-files-per-insert = 1 disables batching, one INSERT per file)
# max-files-per-insert = 100
# Total input size of the spool files in one INSERT
# (also k, m and g units can be used, default "256m")
# max-bytes-per-insert = "256m"
# Send insert_deduplication_token with every INSERT so retries of the same
# batch are idempotent (default true; insert-deduplication-token = false
# disables the token). Check the prerequisites in
# "Insert batching and deduplication" below before keeping it enabled.
# insert-deduplication-token = true

[upload.graphite_index]
type = "index"
table = "graphite_index"
threads = 1
url = "http://localhost:8123/"
timeout = "1m0s"
cache-ttl = "12h0m0s"
# Write tomorrow's daily index/tagged rows during the last part of the day
# (spread per series), so midnight does not cause an insert burst; "0"
# disables; must be >= 0 and < 24h; only index and tagged uploaders
daily-prewrite = "1h"
# Store hash of metric in memory instead of full metric name
# Allowed values: "", "city64" (empty value - disabled)
hash = ""
# If daily index should be disabled, default is `false`
disable-daily-index = false

# # You can define additional upload destinations of any supported type:
# # - points
# # - index
# # - tagged (is described below)
# # - points-reverse (same scheme as points, but path 'a1.b2.c3' stored as 'c3.b2.a1')

# # For uploaders with types "points" and "points-reverse" there is a possibility to ignore data using patterns. E.g.
# [upload.graphite]
# type = "graphite"
# table = "graphite.points"
# threads = 1
# url = "http://localhost:8123/"
# timeout = "30s"
# ignored-patterns = [
#     "a1.b2.*.c3",
# ]

# # Extra table which can be used as index for tagged series
# # Also, there is an opportunity to avoid writing tags for some metrics.
# # Example below, ignored-tagged-metrics.
# [upload.graphite_tagged]
# type = "tagged"
# table = "graphite_tagged"
# threads = 1
# url = "http://localhost:8123/"
# timeout = "1m0s"
# cache-ttl = "12h0m0s"
# daily-prewrite = "1h"  # see the same option in [upload.graphite_index] above
# ignored-tagged-metrics = [
#     "a.b.c.d",  # all tags (but __name__) will be ignored for metrics like a.b.c.d?tagName1=tagValue1&tagName2=tagValue2...
#     "*",  # all tags (but __name__) will be ignored for all metrics; this is the only special case with wildcards
# ]
#
# It is possible to connect to clickhouse with OpenSSL certificates (mTLS) like below:
# [upload.graphite]
# type = "points"
# table = "graphite"
# threads = 1
# compress-data = true
# zero-timestamp = false
# timeout = "1m0s"
# url = "https://localhost:8443/" # url is https
# [upload.graphite.tls]
# ca-cert = [ "<path/to/rootCA.crt>", "<path/to/other/rootCA.crt>" ]
# server-name = "<server-name>"
# insecure-skip-verify = false # if true, server certificates will not be validated
# [[upload.graphite.tls.certificates]]
# key = "<path/to/client.key>"
# cert = "<path/to/client.crt>"

[udp]
listen = ":2003"
enabled = true
# drop received point if timestamp > now + value. 0 - don't drop anything
drop-future = "0s"
# drop received point if timestamp < now - value. 0 - don't drop anything
drop-past = "0s"
# drop metrics with names longer than this value. 0 - don't drop anything
drop-longer-than = 0

[tcp]
listen = ":2003"
enabled = true
drop-future = "0s"
drop-past = "0s"
drop-longer-than = 0

[pickle]
listen = ":2004"
enabled = true
drop-future = "0s"
drop-past = "0s"
drop-longer-than = 0

# https://github.com/lomik/carbon-clickhouse/blob/master/grpc/carbon.proto
[grpc]
listen = ":2005"
enabled = false
drop-future = "0s"
drop-past = "0s"
drop-longer-than = 0

[prometheus]
listen = ":2006"
enabled = false
drop-future = "0s"
drop-past = "0s"
drop-longer-than = 0

[telegraf_http_json]
listen = ":2007"
enabled = false
drop-future = "0s"
drop-past = "0s"
drop-longer-than = 0
# the character to join telegraf metric and field (default is "_" for historical reason and Prometheus compatibility)
concat = "."

# Golang pprof + some extra locations
#
# Last 1000 points dropped by "drop-future", "drop-past" and "drop-longer-than" rules:
# /debug/receive/tcp/dropped/
# /debug/receive/udp/dropped/
# /debug/receive/pickle/dropped/
# /debug/receive/grpc/dropped/
# /debug/receive/prometheus/dropped/
# /debug/receive/telegraf_http_json/dropped/
[pprof]
listen = "localhost:7007"
enabled = false

# You can use tag matching like in InfluxDB. Format is exactly the same.
# It will parse all metrics that don't have tags yet.
# For more information see https://docs.influxdata.com/influxdb/v1.7/supported_protocols/graphite/
# Example:
# [convert_to_tagged]
# enabled = true 
# separator = "_"
# tags = ["region=us-east", "zone=1c"]
# templates = [
#     "generated.* .measurement.cpu  metric=idle",
#     "* host.measurement* template_match=none",
# ] 
```

## Behaviour when ClickHouse is unavailable

While ClickHouse is unreachable carbon-clickhouse keeps working by itself:

- Received data is buffered ("spooled") in the data directory (`data.path`)
  as chunk files and uploaded as soon as ClickHouse answers again. A chunk
  is deleted from the spool once every upload destination has it, and the
  spool is re-linked and cleaned up automatically (no restart needed).
- Every uploader retries with a shared exponential backoff (1s, doubling up
  to 60s, with jitter) and probes `GET <base-url>/ping` while uploads are
  failing, so it neither hammers ClickHouse nor burns CPU.
- The spool is capped by `data.max-size` (default `0` = unlimited) and
  `data.min-free` (default `1g`). Ingestion is **paused** when the spool
  reaches `max-size`, when free disk space drops below `min-free`, or
  immediately when a write fails with ENOSPC/EDQUOT. It **resumes** only
  when the spool has drained to 90% of `max-size` and free space is back
  above `min-free` + 10% (hysteresis, so the state does not flap while
  usage hovers at the threshold). Clients are expected to fail over to
  other nodes while ingestion is paused.

Behaviour per protocol while paused:

| Protocol | Behaviour |
| --- | --- |
| TCP, pickle | The listening socket and existing connections are closed (relays get "connection refused" and fail over); the listener is re-bound on the same port on resume |
| Prometheus remote-write, telegraf HTTP JSON | HTTP `503` with `Retry-After: 30` |
| gRPC | `codes.Unavailable` ("carbon-clickhouse spool full") |
| UDP | Datagrams are dropped and counted |

Requests already in flight complete normally. Internal metrics (collector,
local endpoint) keep flowing.

Relevant metrics:

- `spool.size`, `spool.free`, `spool.accepting` (1/0), `spool.pauses`
- receivers: `paused` (gauge 0/1), `rejected` (counter)
- writer: `writeErrors`

## Request limits

The HTTP listeners bound what one request may cost before it is parsed, so a
single oversized or hostile request is answered with a status instead of being
expanded in memory:

| Limit | Default | Answer when exceeded |
| --- | --- | --- |
| Request body (prometheus remote-write, telegraf HTTP JSON) | 64 MiB | `413` |
| Snappy decoded payload (prometheus remote-write) | 64 MiB | `413` |
| Labels per time series (prometheus remote-write) | 256 | `400` |
| Label bytes per time series, after percent-escaping (prometheus remote-write) | 64 KiB | `400` |
| Samples per time series (prometheus remote-write) | 2,000 | `400` |
| Spool bytes per request (prometheus remote-write) | 512 MiB | `400` |

The defaults are fixed values, not configuration options. A real Prometheus
remote-write batch stays far below them: a series carries a few dozen labels
at most, and a batch of a few thousand samples is megabytes decoded. A series
over a label or sample budget comes from a misconfigured (or non-Prometheus)
client; the 2,000 sample limit is remote-write's default `max_samples_per_send`,
i.e. what a real client sends per series per request. The spool limit is the
request-wide product of the per-series ones (every sample rewrites its series'
whole key), sized so a legitimate dense batch stays far below it; the `400`
body names the budget that was hit. Note that a budget error late in a
multi-series body answers `400` while the series whose buffers already flushed
stay spooled — whatever is still in the current 512 KiB write buffer is
dropped, and Prometheus does not retry `4xx`, so the remainder is lost.

## Insert batching and deduplication

Every INSERT ClickHouse receives creates a new data part on disk. Sending
many tiny INSERTs per second, as happens while replaying a spool backlog,
overloads the background merges ("too many parts" errors and merge pressure).
The [ClickHouse insert best practice](https://clickhouse.com/docs/best-practices/selecting-an-insert-strategy)
is to batch inserts: at least 1000 rows, ideally 10k–100k rows per batch, and
about one insert per second per client. With the default
`chunk-interval = "1s"` every chunk file is one INSERT, so one hour of outage
would become ~3600 tiny parts per uploader. Batching turns a backlog of N
tiny chunks into ~N/100 parts.

Three per-uploader keys under `[upload.<name>]` control this:

- `max-files-per-insert` (default `100`, `<= 0` falls back to the default) —
  when a worker takes a file from the queue it forms a batch from that file
  plus every other file that is *already queued* (non-blocking drain; nothing
  is waited for or prefetched), up to this many files. `1` disables batching:
  one INSERT per file, like in earlier versions.
- `max-bytes-per-insert` (also `config.Size` units, default `256m`) — budget
  of the *input* spool bytes (file sizes on disk, masters behind the symlinks)
  that one INSERT may carry. A queued candidate that no longer fits is pushed
  back to the queue and handled as part of a later batch. The first file of a
  batch is always included, even if it alone exceeds the budget.
- `insert-deduplication-token` (default `true`) — sends
  `insert_deduplication_token` with every INSERT; `false` omits the parameter
  entirely. With `max-files-per-insert = 1` and the token disabled the
  behaviour is byte-identical to older versions: one INSERT per file, no token.

All files of a batch are streamed into ONE
`INSERT INTO <table> FORMAT RowBinary` request (gzip when `compress-data` is
on). If the INSERT fails, the whole batch — the exact same frozen file set —
is retried with the same token behind the shared per-uploader backoff, with
the `/ping` probe while the remote keeps failing; files that arrive during the
backoff are NOT smuggled into the retry but become a later batch. Files that
vanish from the spool are dropped from the batch without failing the others.
The cached types (`tree`, `index`, `series`, `tagged`) share one series cache
across the whole batch, so each new series is sent exactly once per batch, and
their cache is committed only after the entire batch has been inserted.

### Idempotent retries: the deduplication token

The token is a hex SHA-256 computed over the uploader name and the sorted
base names of the batch files. The same batch always produces the same token,
so a retry after an ambiguous failure ("did the server commit it or not?")
resends the same rows under the same token and ClickHouse discards the
duplicate instead of inserting twice. Files that arrive during a failing
backoff form their own later batch and never mix into a retry. Unmarked files
replayed by the startup rescan produce the same token as their committed
attempt, so replicated tables dedup them as well.

Server-side prerequisites (from the
[ClickHouse dedup guide](https://clickhouse.com/docs/guides/developer/deduplicating-inserts-on-retries)):

- Deduplication is applied **per partition**, and the token is only used when
  deduplication is active for the target table: `Replicated*MergeTree` tables
  (they keep a deduplication log by default) or non-replicated `MergeTree`
  tables with `non_replicated_deduplication_window > 0`. On a plain
  `MergeTree` with the window unset the token is ignored — harmless, but
  retries there are not deduplicated.
- Your ClickHouse version must know the `insert_deduplication_token` setting.
  Check on the target server with:

  ```sql
  SELECT * FROM system.settings WHERE name = 'insert_deduplication_token'
  ```

  Servers that do not know the setting treat it as an unknown setting and
  reject **every** INSERT that carries it, so on such servers set
  `insert-deduplication-token = false` (each uploader keeps sending one
  INSERT per batch as before, just without the token).

Large batches also interact with `[upload.*] timeout`: the default `1m0s` is
the HTTP client timeout for the whole request, including up to
`max-bytes-per-insert` input bytes. Operators with big backlogs and large
budgets may need to raise `timeout`; conversely, a big batch delays the first
finished marker of the files it contains until the whole INSERT succeeds.

## Daily index, caches and the day boundary

The `index`, `tagged`, `tree` and `series` uploaders keep an in-memory cache
(`cache-ttl`, e.g. the example `12h0m0s`) of metric names already written.
For `index`, `tagged` and `series` the cache key contains the day, so a series
row is written again when the day changes or when its cache entry expires (on
the next received point of that series). The `tree` uploader's key is not
day-based: a path prefix is written once, then rewritten only when its entry
expires. The expiry worker runs only while `cache-ttl` is non-zero, and
expiry times are jittered per key over the last 10% of `cache-ttl`, so series
written in the same batch do not all expire (and get rewritten) in the same
minute.

Without pre-writing, every daily index row (a row for the new `Date`) lands
in the first minutes after midnight — an insert burst exactly at the day
boundary (see upstream #130). `daily-prewrite = "1h"` (default for the
`index` and `tagged` uploaders; "0" disables; must be `>= 0` and `< 24h`)
writes tomorrow's rows during the
last part of the current day: each series gets a fixed, hash-based slot
within the window and its next-day row goes out with the first point after
that slot. Trade-off: a series that stops sending inside the window still
shows up in tomorrow's index, without data for that day. Backfilled
(old-timestamp) points are never pre-written — they must not create rows for
days that have long passed.

`disable-daily-index = true` (index uploader only) writes only the tree date
(the `date` option; fixed `1970-02-12` by default) and no daily rows at all;
that also disables pre-writing, and the cache then keys on the fixed tree
date instead of the day, so tree rows are not rewritten at midnight either.

Days are local midnight unless `[data] utc-date = true`.

## Signals

- `SIGUSR1` clears the in-memory caches of the cached uploaders (`index`,
  `tagged`, `tree`, `series`). Send it after deleting rows from the
  `graphite_index` / `graphite_tagged` tables: the caches then miss again and
  every series is rewritten on its next point.
- `SIGUSR2` and `SIGHUP` are ignored.
- `SIGTERM` and `SIGINT` start a clean shutdown.

## Recommended table schema

These are recommendations only — codec sizes depend on your data, measure on
your own load. Column names and types match the tables in "ClickHouse
configuration" above:

```sql
CREATE TABLE graphite (
  Path String CODEC(ZSTD(3)),
  Value Float64 CODEC(Gorilla, LZ4),
  Time UInt32 CODEC(DoubleDelta, LZ4),
  Date Date CODEC(DoubleDelta, LZ4),
  Timestamp UInt32 CODEC(DoubleDelta, LZ4)
) ENGINE = GraphiteMergeTree('graphite_rollup')
PARTITION BY toYYYYMMDD(Date)  -- or toYYYYMM(Date) for coarser partitions
ORDER BY (Path, Time);
```

`Timestamp` is GraphiteMergeTree's version column. With
`zero-timestamp = true` every `Timestamp` is 0 and DoubleDelta compresses it
to almost nothing; the trade-off is that a point sent more than once with
different values keeps an arbitrary one of them after merges (all versions
are equal).

For `graphite_index` and `graphite_tagged`, whose daily rows are written once
per series per day, `PARTITION BY toYYYYMM(Date)` keeps the partition count
low (as in the example tables above).

## Sharded / distributed setups

carbon-clickhouse writes to whatever table its uploaders point at. The usual
sharded layout: run carbon-clickhouse per shard with the uploader table set
to a local `ReplicatedGraphiteMergeTree` (or plain `GraphiteMergeTree`) table,
and serve reads through a `Distributed` table over those local tables:

```sql
-- per shard, e.g. created with "ON CLUSTER <cluster name>"
CREATE TABLE graphite.graphite_local (
  Path String,
  Value Float64,
  Time UInt32,
  Date Date,
  Timestamp UInt32
) ENGINE = ReplicatedGraphiteMergeTree('/clickhouse/tables/{shard}/graphite', '{replica}', 'graphite_rollup')
PARTITION BY toYYYYMM(Date)
ORDER BY (Path, Time);

-- read entrypoint over the local tables of all shards
CREATE TABLE graphite.graphite_all AS graphite.graphite_local
ENGINE = Distributed(cluster, currentDatabase(), graphite_local, rand());
```

Note that `insert-deduplication-token` deduplication (see "Insert batching and
deduplication") only applies to `Replicated*MergeTree` target tables (or
non-replicated `MergeTree` with `non_replicated_deduplication_window > 0`).

In graphite-clickhouse, point a `[[data-table]]` at the `Distributed` table
for queries, but a `Distributed` table has no `GraphiteMergeTree` engine for
`rollup-conf = "auto"` to read rules from, so set `rollup-auto-table` to the
local `GraphiteMergeTree` table:

```toml
[[data-table]]
table = "graphite.graphite_all"
rollup-conf = "auto"
rollup-auto-table = "graphite.graphite_local"
```

## Log rotation

See `deploy/root/etc/logrotate.d/carbon-clickhouse` for a ready-made
logrotate config (daily, 100 MB, keep 10). Plain logrotate (move-and-create,
no `copytruncate`) works: the log writer re-checks whether the open file's
inode still matches the file at the configured path — if the inode differs
(the log was moved/renamed) or the path is gone (unlinked), it reopens /
recreates the log and keeps appending to the new file. The re-check is
gated to about once per second across writes and a background ticker, so at
most a short tail of lines may still land in the rotated file. The periods
are tunable with `timeout` and `interval` query parameters on the `file`
setting in `[logging]`, e.g. `file = "/var/log/carbon-clickhouse/carbon-clickhouse.log?interval=5s"`.

## Several listeners per protocol

Each receiver binds a single address (`listen`); listening on several ports
or addresses for the same protocol is not supported. If you need that, put a
proxy such as haproxy in front of carbon-clickhouse and let it bind the extra
ports/addresses and forward to the single receiver listener.

