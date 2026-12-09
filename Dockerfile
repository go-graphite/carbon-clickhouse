FROM golang:1.27-alpine3.25 AS builder

# the Makefile exports GOFLAGS += -mod=vendor and passes $(GO_BUILD_FLAGS) (-trimpath)
ENV CGO_ENABLED=0

WORKDIR /go/src/github.com/lomik/carbon-clickhouse

COPY . .

RUN apk --no-cache add make git

RUN make

FROM alpine:3.25

RUN apk --no-cache add ca-certificates tzdata
WORKDIR /

RUN adduser -S -D -H carbon
USER carbon

COPY --from=builder /go/src/github.com/lomik/carbon-clickhouse/carbon-clickhouse ./usr/bin/carbon-clickhouse

CMD ["carbon-clickhouse"]
