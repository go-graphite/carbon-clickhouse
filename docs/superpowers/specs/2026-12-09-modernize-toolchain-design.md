# Toolchain, dependencies, security and CI modernisation — design

Date: 2026-12-09
Status: approved by user ("write plan 1 and run it"); stacked on `spool-backpressure`

## Intent

Bring carbon-clickhouse onto a supported Go toolchain and current
dependencies, remove known vulnerabilities, harden the network-facing HTTP
receivers, and make CI/release/Docker workflows work on today's GitHub.

## Findings (as of 4cedaf4 + spool-backpressure)

- `go.mod` says `go 1.23.0`; supported Go releases today are 1.27.x and 1.26.x
  (latest 1.27.5 / 1.26.12).
- `govulncheck` reports reachable vulnerabilities in `golang.org/x/net` 0.38
  (fixed ≥ 0.60/0.62) and `google.golang.org/grpc` 1.56.3 (fixed ≥ 1.83.1),
  plus module-level ones in `golang.org/x/text`.
- Very old direct deps: `BurntSushi/toml` v0.3.1 (→ v1.6.0), `go.uber.org/zap`
  v1.7.1 (→ v1.28.0), `lomik/zapwriter` 2017 (→ 2021 pseudo-version),
  `golang/snappy` 2017 (→ v1.0.0), `testify` v1.7.0 (→ v1.12.1),
  `msaf1980/go-stringutils` v0.1.4 (→ v0.1.6), `pierrec/lz4` v2.5.2
  (→ v2.6.1).
- `io/ioutil` (deprecated) in 10 files; `grpc.Dial`/`WithInsecure` and
  `ptypes/empty` deprecated.
- Prometheus/telegraf HTTP receivers read request bodies without limit
  (`ReadAll`), Prometheus decodes snappy without a decoded-size limit
  (decompression bomb), servers have no `ReadHeaderTimeout`/`IdleTimeout`.
- CI: tests on Go ^1.20/^1.21; duplicated test step; integration job uses an
  undefined `matrix.go`; `::set-output` (removed); archived
  `actions/upload-release-asset@v1`; `docker/*` actions v1–v3; no
  `permissions:`; no govulncheck; no dependabot. Packagecloud targets list
  EOL distros (xenial, bionic, stretch, buster, el7). `Makefile` creates a
  temp dir on every invocation (`TEMPDIR:=$(shell mktemp -d)`, unused).
  Docker images unpinned (`golang:alpine`, `alpine:latest`), runs as root.
- e2e tests use ClickHouse 21.3 / 22.8 (EOL) and short image names (break on
  podman).

## Decisions (my calls; user delegated the how)

- `go 1.26.0` in go.mod (oldest supported), no `toolchain` line; CI matrix
  `oldstable` + `stable`.
- Upgrade every direct dependency to its latest version **within its current
  major**, plus `BurntSushi/toml` to v1 (API-compatible for our use). Keep
  `pierrec/lz4` on v2 (v4 is a new module with a different API; follow-up),
  keep `golang/protobuf` v1.5.4 / `gogo/protobuf` (generated code; no
  regeneration). Keep vendoring.
- HTTP limits are constants, not config: request body 64 MiB, Prometheus
  snappy decoded length 256 MiB; `ReadHeaderTimeout` 10 s, `IdleTimeout` 2 min.
  Oversized → 413.
- CI: actions pinned to current major tags (checkout v7, setup-go v7,
  upload-artifact v7, download-artifact v8, codeql-action v4,
  docker/metadata v6, login v4, build-push v7, setup-buildx v4,
  softprops/action-gh-release v3), `permissions: contents: read` by default,
  concurrency cancel for PRs, govulncheck job, dependabot for gomod /
  github-actions / docker (weekly). Workflows trigger on PRs to any branch.
  Packagecloud pushes only when the secret exists. nfpm v2.49.0.
- Packagecloud targets: ubuntu jammy/noble, debian bookworm/trixie, el/8,9,10.
- Docker: `golang:1.27-alpine3.25` builder, `alpine:3.25` runtime, non-root
  user, `CGO_ENABLED=0 -trimpath`.
- e2e: ClickHouse `25.8`, `26.8` (LTS) and `latest`, fully qualified
  `docker.io/...` image names.

## Non-goals

- lz4 v4 migration, protobuf regeneration, golangci-lint adoption.
- Changing config format or behaviour beyond the HTTP limits.
