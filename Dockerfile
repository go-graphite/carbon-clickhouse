# The builder runs on the build host and cross-compiles for the target
# platform, so multi-arch images need no emulation.
FROM --platform=$BUILDPLATFORM golang:1.27-alpine3.25 AS builder

ARG TARGETOS
ARG TARGETARCH

# the Makefile exports GOFLAGS += -mod=vendor and passes $(GO_BUILD_FLAGS) (-trimpath)
ENV CGO_ENABLED=0

WORKDIR /go/src/github.com/lomik/carbon-clickhouse

RUN apk --no-cache add make git

COPY . .

RUN GOOS=$TARGETOS GOARCH=$TARGETARCH make

FROM alpine:3.25

RUN apk --no-cache add ca-certificates tzdata
WORKDIR /

RUN adduser -S -D -H carbon
USER carbon

COPY --from=builder /go/src/github.com/lomik/carbon-clickhouse/carbon-clickhouse ./usr/bin/carbon-clickhouse

CMD ["carbon-clickhouse"]
