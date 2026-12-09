# Toolchain, Dependencies, Security and CI Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** carbon-clickhouse builds on supported Go, has no known reachable vulnerabilities, limits untrusted HTTP input, and has working, current CI/release/Docker workflows.

**Architecture:** No functional redesign. Module upgrades with vendoring refreshed, mechanical API modernisation, three hardening changes in the HTTP receivers, and rewritten GitHub workflows.

**Tech Stack:** Go 1.26/1.27, Go modules with `vendor/`, GitHub Actions, Docker, nfpm.

**Spec:** `docs/superpowers/specs/2026-12-09-modernize-toolchain-design.md`

## Global Constraints

- `go.mod`: `go 1.26.0`, no `toolchain` directive. Keep `vendor/` (Makefile uses `-mod=vendor`); always finish with `go mod tidy && go mod vendor`.
- Dependency targets (latest within major unless noted): `BurntSushi/toml` v1.6.0, `go.uber.org/zap` v1.28.0, `lomik/zapwriter` latest pseudo-version (v0.0.0-20210624082824-c1161d1eb463), `golang/snappy` v1.0.0, `stretchr/testify` v1.12.1, `msaf1980/go-stringutils` v0.1.6, `pierrec/lz4` v2.6.1+incompatible (stay on v2), `golang.org/x/net` latest, `google.golang.org/grpc` latest (≥ 1.85.1), indirect `golang.org/x/{sys,text}` and `google.golang.org/protobuf` latest. Keep `golang/protobuf` v1.5.4 and `gogo/protobuf`.
- `govulncheck ./...` must report **no** vulnerabilities in the "Symbol Results" section after Task 1.
- HTTP limits: body 64 MiB (`maxHTTPBodySize = 64 << 20`), snappy decoded length 256 MiB (`maxSnappyDecodedSize = 256 << 20`), `ReadHeaderTimeout: 10 * time.Second`, `IdleTimeout: 2 * time.Minute`; too large → HTTP 413.
- Action majors: `actions/checkout@v7`, `actions/setup-go@v7`, `actions/upload-artifact@v7`, `actions/download-artifact@v8`, `github/codeql-action/*@v4`, `docker/metadata-action@v6`, `docker/login-action@v4`, `docker/build-push-action@v7`, `docker/setup-buildx-action@v4`, `softprops/action-gh-release@v3`, `golang/govulncheck-action@v1`. nfpm `v2.49.0`.
- Images: builder `golang:1.27-alpine3.25`, runtime `alpine:3.25`.
- Tests: `GOFLAGS=-mod=vendor nice -n 19 go test -race -p 4 ./...`. Never more than 4 parallel jobs. No temp files under `$HOME`.
- Existing on-disk spool format and config file format must keep working (the TOML v1 decoder must accept the existing configs in `tests/*/carbon-clickhouse.conf.tpl` and `-config-print-default` output).

## Review Focus

1. **TOML v1 is stricter** (e.g. duplicate keys, mixed-type arrays, integer → `config.Size`/`Duration` via `TextUnmarshaler`) → existing user configs must still load. Test: Task 1 `TestConfigCompat` loads `-config-print-default` output and the README sample config.
2. **zap upgrade changes field types / logger construction** → zapwriter config still produces file + stderr logging with the same levels. Test: Task 1 build + the e2e `TestAppPausesAndRecovers` (uses logging config).
3. **grpc upgrade with old generated code** (`SupportPackageIsVersion4`, `golang/protobuf` empty type) → gRPC Store/StoreSync still work. Test: existing receiver gRPC tests pass under `-race`.
4. **Body limit hit mid-request** → 413, no partial data written to the spool. Test: Task 2 `TestPrometheusBodyTooLarge`, `TestTelegrafBodyTooLarge`.
5. **Fork without secrets** → release/test workflows must not fail on packagecloud push. Test: Task 3 workflow `if:` guards, verified by the PR CI run in the fork.

---

### Task 1: Go version, dependency upgrades, API modernisation

**Files:**
- Modify: `go.mod`, `go.sum`, `vendor/**` (regenerated), every non-vendor `.go` file using `io/ioutil` (10 files: `cmd/e2e-test/{e2etesting,carbon_clickhouse,clickhouse,main}.go`, `carbon/config.go`, `helper/RowBinary/reader_test.go`, `receiver/{prometheus,telegraf_http_json}.go`, `uploader/base.go`, `writer/link.go`), `receiver/grpc.go` and `grpc/carbon.pb.go` only if the `empty` import breaks, `receiver/grpc_sender/loadtest.go` (`grpc.NewClient` + `insecure.NewCredentials()`), any file the zap/toml upgrades break.
- Create: `carbon/config_compat_test.go`

**Interfaces:** none new.

- [ ] **Step 1: Write failing test** `TestConfigCompat` in `carbon/config_compat_test.go`: render `PrintDefaultConfig()` output (capture stdout or refactor to a helper returning `[]byte` — `func DefaultConfigTOML() ([]byte, error)` used by `PrintDefaultConfig`), write it to `t.TempDir()`, `ReadConfig(path, true)` → no error, `Data.MinFree.Value() == 1<<30`, `Data.MaxSize.Value() == 0`; same with a config where `max-size = 0` is a bare integer and `chunk-max-size = "16m"`.
- [ ] **Step 2:** run it on the current deps → it should pass already (it pins behaviour before the upgrade; if it fails, fix before upgrading).
- [ ] **Step 3:** set `go 1.26.0`; `go get` the targets from Global Constraints; `go mod tidy`; `go mod vendor`; fix compile errors from zap/toml/grpc/snappy upgrades; replace all `io/ioutil` uses (`os.ReadFile`, `os.ReadDir`, `io.ReadAll`, `os.MkdirTemp`; `ioutil.ReadDir` → `os.ReadDir` returns `DirEntry` — use `.Info()` where size/mtime is needed, e.g. `uploader/base.go` scanDir); `loadtest.go` → `grpc.NewClient(..., grpc.WithTransportCredentials(insecure.NewCredentials()))`.
- [ ] **Step 4:** `GOFLAGS=-mod=vendor go vet ./...` clean; `GOFLAGS=-mod=vendor nice -n 19 go test -race -p 4 ./...` green (incl. `TestConfigCompat`, `TestAppPausesAndRecovers`); `make` builds; `govulncheck ./...` → "No vulnerabilities found" in symbol results (paste the summary).
- [ ] **Step 5:** commit `build: require Go 1.26, upgrade dependencies, drop io/ioutil`.

---

### Task 2: HTTP receiver hardening

**Files:**
- Modify: `receiver/prometheus.go`, `receiver/telegraf_http_json.go`
- Create: `receiver/http_limits.go` (constants + shared `readLimitedBody(w http.ResponseWriter, r *http.Request) ([]byte, int, error)` returning the HTTP status to use on error), `receiver/http_limits_test.go`

**Interfaces:**
- Produces: `const maxHTTPBodySize = 64 << 20`, `const maxSnappyDecodedSize = 256 << 20`, `func readLimitedBody(w http.ResponseWriter, r *http.Request) ([]byte, int, error)` (uses `http.MaxBytesReader`; `*http.MaxBytesError` → 413, other errors → 400).
- Prometheus: before `snappy.Decode`, `snappy.DecodedLen(compressed)`; error → 400; `> maxSnappyDecodedSize` → 413.
- Both `http.Server`s gain `ReadHeaderTimeout: 10 * time.Second`, `IdleTimeout: 2 * time.Minute`.
- Gate check from the spool work stays first in `ServeHTTP`.

- [ ] **Step 1: Write failing tests** in `receiver/http_limits_test.go`:
  - `TestPrometheusBodyTooLarge`: POST body of `maxHTTPBodySize+1` bytes → 413; nothing on writeChan within 100 ms.
  - `TestPrometheusSnappyBomb`: a valid snappy stream whose `DecodedLen` > 256 MiB (construct the varint length header `binary.PutUvarint(maxSnappyDecodedSize+1)` followed by garbage) → 413 without allocating it.
  - `TestTelegrafBodyTooLarge`: → 413.
  - `TestHTTPServerTimeouts`: start each receiver on `127.0.0.1:0`; reflectively not needed — expose `func (rcv *PrometheusRemoteWrite) server() *http.Server` (unexported accessor, stored on the struct) and assert `ReadHeaderTimeout == 10s`, `IdleTimeout == 2m`; same for telegraf.
- [ ] **Step 2:** `go test -race -run 'TooLarge|Bomb|Timeouts' ./receiver/` → FAIL.
- [ ] **Step 3:** implement per Interfaces.
- [ ] **Step 4:** `GOFLAGS=-mod=vendor nice -n 19 go test -race -count=3 -p 4 ./receiver/` → PASS; `go vet ./receiver/`.
- [ ] **Step 5:** commit `fix(receiver): limit HTTP body and snappy size, add header/idle timeouts`.

---

### Task 3: CI, release, Docker, packaging, e2e images

**Files:**
- Modify: `.github/workflows/tests.yml`, `.github/workflows/release.yml`, `.github/workflows/docker.yml`, `.github/workflows/codeql.yml`, `Dockerfile`, `Makefile`, `tests/*/test.toml` (ClickHouse versions), `cmd/e2e-test/clickhouse.go` (fully qualified default images)
- Create: `.github/dependabot.yml`, `.dockerignore`

**Interfaces / exact content decisions:**
- All workflows: top-level `permissions: contents: read` (jobs widen only what they need), triggers `push: branches: [master]` (+ tags where they had them) and `pull_request:` with **no** branch filter; `concurrency: { group: ${{ github.workflow }}-${{ github.ref }}, cancel-in-progress: ${{ github.event_name == 'pull_request' }} }`.
- `tests.yml`:
  - job `tests`: matrix `go: [oldstable, stable]`, `setup-go@v7` with `go-version: ${{ matrix.go }}`, `make`, `make test` once (CGO_ENABLED=1 for `-race`), the `TZ=Etc/GMT+5` run, packaging check with nfpm v2.49.0, artifact upload `packages-${{ matrix.go }}`; packagecloud push only `if: github.event_name == 'push' && matrix.go == 'stable' && env.PACKAGECLOUD_TOKEN != ''` with the token in job `env`.
  - job `govulncheck`: `golang/govulncheck-action@v1` with `go-version-input: stable`, `go-package: ./...`.
  - job `integration_tests`: `setup-go@v7` `go-version: stable` once (remove the broken `matrix.go` step), then `make e2e-test && ./e2e-test -config tests -abort -rmi`.
  - drop the "Checkout to the latest tag" fetch hack only if `make DEVEL=1` works without tags (`git describe --always` does) — use `actions/checkout@v7` with `fetch-depth: 0` instead.
- `release.yml`: `setup-go@v7` `go-version: stable`; replace `::set-output`/matrix fan-out and `actions/upload-release-asset@v1` with one job that builds, tests, checks the version, then `softprops/action-gh-release@v3` with `files: |` `*.deb` `*.rpm` `sha256sum` `md5sum`; job `permissions: contents: write`; packagecloud push guarded on the secret as above.
- `docker.yml`: metadata v6, setup-buildx v4, login v4 (only on non-PR), build-push v7 with `platforms: linux/amd64` and `cache-from/to: type=gha`; job `permissions: contents: read, packages: write`.
- `codeql.yml`: v4 actions, `permissions: security-events: write, contents: read`, `build-mode: manual` with `make` (vendored build), drop template comments.
- `dependabot.yml`: version 2; ecosystems `gomod` (`/`, weekly, group all minor/patch into one PR), `github-actions` (`/`, weekly), `docker` (`/`, weekly).
- `Dockerfile`: `FROM golang:1.27-alpine3.25 AS builder`, `ENV CGO_ENABLED=0`, `RUN apk --no-cache add make git`, `RUN make` with `GOFLAGS="-mod=vendor -trimpath"`; runtime `FROM alpine:3.25`, `apk add ca-certificates tzdata`, `adduser -S -D -H carbon`, `USER carbon`, same binary path and `CMD`. `.dockerignore`: `.git`, `out`, `*.deb`, `*.rpm`, `carbon-clickhouse`, `e2e-test`.
- `Makefile`: remove the unused `TEMPDIR` line; `GO_BUILD_FLAGS ?= -trimpath`, used in both build rules; packagecloud targets: `el/8 el/9 el/10`, `ubuntu/jammy ubuntu/noble`, `debian/bookworm debian/trixie`.
- e2e: in every `tests/*/test.toml`, replace ClickHouse versions `21.3`/`22.8` with `25.8` and `26.8` (keep `latest`); `ClickhouseDefaultImage = "docker.io/clickhouse/clickhouse-server"`, `ClickhouseOldImage = "docker.io/yandex/clickhouse-server"`.

- [ ] **Step 1:** write the workflow/Docker/Makefile changes.
- [ ] **Step 2:** validate locally: `actionlint` if available (`command -v actionlint`; else `python3 -I -c 'import yaml,sys; [yaml.safe_load(open(f)) for f in sys.argv[1:]]' .github/workflows/*.yml .github/dependabot.yml`); `make clean && make && make DEVEL=1 gox-build` builds; `podman build --network=private -t cch-test:local . ` if podman is available (rootless; then `podman run --rm cch-test:local carbon-clickhouse -version` and `podman rmi cch-test:local`), otherwise state it was not run.
- [ ] **Step 3:** if podman is available, run `make e2e-test && DOCKER_E2E=podman ./e2e-test -config tests -abort -rmi` (check `cmd/e2e-test` for how the container CLI is chosen) and report per-config results; remove the `e2e-test` binary afterwards.
- [ ] **Step 4:** commit `ci: modernise workflows, add govulncheck and dependabot; pin Docker images`.
- [ ] **Step 5 (controller, not the implementer):** push the branch, open the stacked PR, and confirm all workflows go green in the fork.
