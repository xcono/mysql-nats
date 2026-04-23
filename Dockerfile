# syntax=docker/dockerfile:1.7

FROM golang:1.25-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux go build \
    -trimpath \
    -ldflags "-s -w" \
    -o /out/mysql-nats .

FROM alpine:3.20

RUN apk add --no-cache ca-certificates mariadb-client tzdata \
    && adduser -D -H -u 10001 app

COPY --from=builder /out/mysql-nats /usr/local/bin/mysql-nats

USER app
ENTRYPOINT ["/usr/local/bin/mysql-nats"]
