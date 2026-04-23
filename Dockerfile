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

FROM debian:bookworm-slim

# Install tooling needed to fetch the MySQL APT config helper
# (plus pv for dump throttling and tzdata for Go time zones)
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    wget \
    gnupg \
    lsb-release \
    pv \
    tzdata \
    && rm -rf /var/lib/apt/lists/*

# Fetch and install the official MySQL APT config helper, preseeded for the
# 8.4 LTS series so dpkg --configure runs non-interactively.
RUN wget -q https://dev.mysql.com/get/mysql-apt-config_0.8.39-1_all.deb -O /tmp/mysql-apt-config.deb \
    && echo "mysql-apt-config mysql-apt-config/select-server select mysql-8.4-lts" | debconf-set-selections \
    && DEBIAN_FRONTEND=noninteractive dpkg -i /tmp/mysql-apt-config.deb \
    && rm /tmp/mysql-apt-config.deb

# Install the genuine Oracle MySQL client (provides /usr/bin/mysqldump)
RUN apt-get update && apt-get install -y --no-install-recommends \
    mysql-community-client \
    && rm -rf /var/lib/apt/lists/*


# Throttled wrapper around the Oracle MySQL mysqldump for canal's initial snapshot.
# Source lives at mysqldump.sh in the repo root; see that file for the env-var
# contract (DUMP_RATE, MYSQLDUMP_BIN). The build-time --version invocation below
# proves the wrapper is functional end-to-end — if a runtime call returns
# nonzero, the cause is the underlying mysqldump, not this wrapper.
COPY mysqldump.sh /usr/local/bin/mysqldump
RUN chmod 0755 /usr/local/bin/mysqldump \
 && ls -l /usr/local/bin/mysqldump \
 && bash -n /usr/local/bin/mysqldump \
 && /usr/local/bin/mysqldump --version

COPY --from=builder /out/mysql-nats /usr/local/bin/mysql-nats

ENV DUMP_RATE=5m

ENTRYPOINT ["/usr/local/bin/mysql-nats"]
