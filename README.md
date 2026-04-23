# mysql-nats — a thin MySQL → NATS CDC wire

A single Go binary that reads MySQL binlog via [go-mysql/canal][canal]
and publishes **one NATS message per row event** onto the JetStream
subject `cdc.binlog`. NATS is embedded in the same process; JetStream is
this bus's private fan-out, not shared infrastructure.

The design philosophy is deliberately minimal: no transaction grouping,
no envelope splitting, no per-tenant routing, no DLQ. One row = one
message, tagged with the transaction GTID in a header so consumers who
want transactional semantics can reassemble on their side.

Think of it as the Go-native equivalent of a hand-rolled
[Redpanda Connect][rpc] `mysql_cdc → nats_jetstream` pipeline, sized
for a single MySQL instance and tailored to fit in [one actor][actor]'s
event source.

[canal]: https://github.com/go-mysql-org/go-mysql
[rpc]: https://docs.redpanda.com/redpanda-connect/components/inputs/mysql_cdc/
[actor]: https://github.com/xcono/actor

---

## Architecture

```
MySQL binlog ──► canal ──► OnRow ──► JetStream (cdc.binlog)
                             │
                             └── OnXID ──► JetStream KV (cdc_checkpoint)
```

- **canal** tails the MySQL binlog (starting with an initial `mysqldump`
  if there's no checkpoint) and invokes our handler callbacks in
  single-threaded order.
- **`OnRow`** immediately publishes one NATS message per row, synchronously
  waiting for the JetStream ack before returning. No buffering.
- **`OnXID`** (transaction commit) writes the resume position to a single
  KV key. Publishing happens first, checkpointing second — a crash in
  between is caught by JetStream's dedup window (`Nats-Msg-Id` = binlog
  position) on replay.

The only durability surface is JetStream. Stream retention is set to
match MySQL binlog retention, so a consumer that stays within the
window is free to re-subscribe from any earlier stream sequence. There
are no local files, no separate queue, no message envelope — the stream
IS the event log for its retention window.

---

## Message contract

Each NATS message on `cdc.binlog` corresponds to exactly one row change.

### Body (JSON)

```json
{
  "schema": "sales",
  "table":  "orders",
  "action": "update",
  "pk":     [123],
  "before": {"id": 123, "status": "pending"},
  "after":  {"id": 123, "status": "paid"}
}
```

- `action` is `insert`, `update`, or `delete`.
- `before` is `null` for `insert`; `after` is `null` for `delete`.
- `pk` preserves composite-key ordering.
- `SetEscapeHTML(false)`: `<`, `>`, `&` in string values pass through
  unchanged (this is a machine-to-machine wire, not a browser).

### Headers

| Header         | Format                                     | Presence             |
|----------------|--------------------------------------------|----------------------|
| `Nats-Msg-Id`  | `<binlog_file>:<binlog_pos>` or `dump.<seq>` | always               |
| `X-CDC-Gtid`   | GTID of the containing transaction         | binlog phase only    |
| `X-CDC-Ts`     | RFC3339 UTC seconds                        | always               |
| `X-CDC-Phase`  | `binlog` or `dump`                         | always               |

**Group by transaction (optional):** filter messages by `X-CDC-Gtid`.
Messages sharing the same GTID belong to the same MySQL transaction,
in binlog order. Consumers who don't need transactional semantics can
ignore the header and treat the stream as a flat sequence.

---

## How it works

### Cold start (no checkpoint)

1. `canal.Dump()` runs `mysqldump` (configured via `dump_databases`,
   with `SkipMasterData=true` to avoid `FLUSH TABLES`).
2. Each dumped row fires `OnRow`, producing a message with
   `Nats-Msg-Id: dump.<seq>` and `X-CDC-Phase: dump`.
3. When the dump completes, canal fires `OnPosSynced(force=true)` with
   the post-dump binlog position. The handler writes the first
   checkpoint, flips out of dump mode, and transitions to binlog tail.
4. Subsequent binlog events go through `OnRow` → publish, then `OnXID`
   → checkpoint.

### Restart (checkpoint present)

1. `main` loads the checkpoint, parses the stored GTID set, calls
   `canal.StartFromGTID(set)`. Canal skips the dump entirely and
   resumes replay from the deltas after the recorded set.
2. Any duplicate rows re-delivered by canal (e.g. if the crash
   happened between a publish ack and the checkpoint write) are
   silently dropped by JetStream's dedup window keyed on
   `Nats-Msg-Id`.

### Mid-dump crash

Dump is **not resumable**. If the process dies before
`OnPosSynced(force=true)` runs, no checkpoint is written and the next
start re-dumps from scratch. Recovery path: drop the
`cdc_checkpoint` KV key and purge the stream, then restart. The
re-dump assigns a new process-scoped `X-CDC-Ts` to dump rows, so any
previously emitted dump messages are distinguishable by timestamp.

---

## Invariants

These are the load-bearing rules. Violating any of them breaks replay
safety or downstream consistency.

1. **Publish in `OnRow`, checkpoint in `OnXID`.** One row = one
   message, immediately. Never buffer. Never publish from `OnXID`.
2. **Publish first, checkpoint second.** A crash between publish-ack
   and KV write is benign; the reverse order would lose data.
3. **Dedup identity = `<binlog_file>:<binlog_pos>` (or `dump.<seq>`).**
   Stateless, globally unique, byte-identical on canal replay — which
   is what makes JetStream's `Duplicates` window the safety net for
   crash-replay.
4. **Fail-stop.** No DLQ, no skip-and-log. Any publish or checkpoint
   error halts the pipeline. An operator decides whether to clear the
   condition and resume.
5. **Single firehose.** One stream, one subject (`cdc.binlog`), one KV
   key (`position`). Tenant routing, per-table fan-out, and schema-aware
   filtering are downstream concerns.

---

## Built on

- [nats-io/nats-server/v2][server] — the embedded NATS JetStream server.
- [nats-io/nats.go][natsgo] — the Go client, including the `jetstream` sub-package.
- [go-mysql-org/go-mysql/canal][canal-pkg] — MySQL binlog reader + initial-dump driver.
- [`log/slog`][slog] — structured JSON logs on stderr.

Optional for smoke-testing:
- [nats-io/natscli][natscli] — the `nats` CLI for subscribing, peeking, KV inspection.

[server]: https://github.com/nats-io/nats-server
[natsgo]: https://github.com/nats-io/nats.go
[canal-pkg]: https://github.com/go-mysql-org/go-mysql/tree/master/canal
[slog]: https://pkg.go.dev/log/slog
[natscli]: https://github.com/nats-io/natscli

---

## MySQL requirements

### Server settings

```
gtid_mode                 = ON
enforce_gtid_consistency  = ON
binlog_format             = ROW
binlog_row_image          = FULL
```

### Minimum grants

```sql
CREATE USER 'bus_user'@'%' IDENTIFIED BY 'bus_password';
GRANT RELOAD, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'bus_user'@'%';
GRANT SELECT ON your_db.* TO 'bus_user'@'%';
```

**Why `RELOAD`.** canal invokes `mysqldump` during the initial dump;
`RELOAD` is needed for its session `FLUSH TABLES`. We set
`Dump.SkipMasterData=true` so the stricter `FLUSH TABLES WITH READ
LOCK` path is skipped, and `Dump.Databases` so the dump is scoped to
your database(s) (avoids `--all-databases`, which would additionally
require `PROCESS`).

---

## Quick start

### 1. Build

```bash
go build ./...
```

Produces a `mysql-nats` binary at the module root.

### 2. Configure

Copy `config.example.json` and edit for your environment:

```json
{
  "canal": {
    "addr": "127.0.0.1:3306",
    "user": "bus_user",
    "password": "bus_password",
    "server_id": 3001,
    "dump_path": "/usr/local/bin/mysqldump",
    "dump_databases": ["your_db"],
    "include_table_regex": ["your_db\\..*"]
  },
  "nats": {
    "store_dir": "/var/lib/cdc/nats",
    "listen_addr": "127.0.0.1:4222",
    "stream":   { "name": "cdc_binlog", "max_bytes": 1073741824, "max_age": "24h" },
    "kv_bucket": "cdc_checkpoint",
    "duplicates_window": "5m"
  },
  "app": { "log_level": "info" }
}
```

`server_id` must be unique on the MySQL instance. Collisions evict the
earlier session. Convention in this project's dev setup: use `3000+`.

### 3. Run

```bash
./mysql-nats -config config.json
```

Or directly from source:

```bash
go run . -config config.json
```

SIGINT / SIGTERM triggers a clean shutdown: ctx is cancelled, canal is
closed, NATS drains, the process exits. There is no separate stop
command.

### 4. Observe

In another terminal, using the [NATS CLI][natscli]:

```bash
# Subscribe to every message on the firehose.
nats --server nats://127.0.0.1:4222 sub cdc.binlog

# Peek at the current resume position.
nats --server nats://127.0.0.1:4222 kv get cdc_checkpoint position --raw

# Stream stats.
nats --server nats://127.0.0.1:4222 stream info cdc_binlog
```

Then run some INSERT/UPDATE/DELETE against MySQL and watch the messages
arrive. A non-empty `position` in KV confirms the initial dump completed.

---

## Docker

A multi-stage `Dockerfile` at the repo root produces an image bundling
the Go binary, Oracle's `mysqldump` 8.4 LTS, and a `pv`-based throttle
wrapper for the initial dump phase. Tagged releases (`v*`) are built
and pushed to GHCR by `.github/workflows/docker.yaml`.

### Pull

```bash
docker pull ghcr.io/xcono/mysql-nats:latest
```

### Run

The image expects two mount points: a config file and a writable
directory for JetStream's file storage. The config's `dump_path` must
point at `/usr/local/bin/mysqldump` (the throttle wrapper); see
[Rate limiting the initial dump](#rate-limiting-the-initial-dump).

```bash
docker run -d --name mysql-nats \
  --network host \
  -v /etc/mysql-nats/config.json:/etc/mysql-nats/config.json:ro \
  -v /var/lib/cdc/nats:/var/lib/cdc/nats \
  -e DUMP_RATE=5m \
  ghcr.io/xcono/mysql-nats:latest \
  -config /etc/mysql-nats/config.json
```

`--network host` is the simplest path when MySQL is on the same host
or a reachable LAN. Use a user-defined Docker network or explicit
`-p 4222:4222` if NATS needs to be reachable from outside the host —
in that case `nats.listen_addr` must bind to `0.0.0.0:4222`, not
`127.0.0.1`.

### Build locally

```bash
docker build -t mysql-nats:dev .
```

The build fetches the MySQL APT config helper from `dev.mysql.com` and
client packages from `repo.mysql.com`. Both must be reachable from the
build environment — if they aren't (corporate proxy, geo-block),
mirror them internally or override the runtime base.

---

## Configuration reference

All fields are required; missing any one of them produces a single
error listing every missing path at startup.

| Path                           | Type     | Notes                                          |
|--------------------------------|----------|------------------------------------------------|
| `canal.addr`                   | string   | MySQL `host:port`.                             |
| `canal.user` / `canal.password`| string   |                                                |
| `canal.server_id`              | uint32   | Unique on the MySQL instance.                  |
| `canal.dump_path`              | string   | Path to the `mysqldump` binary. In the Docker image, point at `/usr/local/bin/mysqldump` (the throttled wrapper around Oracle's `mysqldump` — see "Rate limiting the initial dump"). |
| `canal.dump_databases`         | string[] | Scope of the initial dump. Required.           |
| `canal.include_table_regex`    | string[] | Canal-side filter, regex per entry.            |
| `nats.store_dir`               | string   | Embedded JetStream file storage root.          |
| `nats.listen_addr`             | string   | `host:port`; `:0` picks a free port.           |
| `nats.stream.name`             | string   | Stream name for `cdc.binlog`.                  |
| `nats.stream.max_bytes`        | int64    | Bytes before `DiscardOld` kicks in.            |
| `nats.stream.max_age`          | duration | Go duration string, e.g. `"24h"`.              |
| `nats.kv_bucket`               | string   | KV bucket for the single `position` key.       |
| `nats.duplicates_window`       | duration | JetStream dedup window. `"5m"` is sensible.    |
| `app.log_level`                | string   | `debug` / `info` / `warn` / `error`.           |

Hardcoded (not configurable): subject is always `cdc.binlog`, stream
discard policy is `old`, storage is file-backed, replicas is 1,
retention is `LimitsPolicy`, NATS mode is embedded.

---

## Project layout

Flat on purpose — everything at the module root.

| File                        | Purpose                                             |
|-----------------------------|-----------------------------------------------------|
| `main.go`                   | CLI entry, config load, signal handling, wiring.    |
| `config.go` (+ test)        | JSON config struct, `Load`, `Validate`.             |
| `message.go` (+ test)       | `canal.RowsEvent` → `(body, headers)` pure mapping. |
| `checkpoint.go` (+ test)    | Position + three-way `Load` over a narrow KV port.  |
| `nats.go` (+ test)          | Embedded server lifecycle, stream/KV provisioning, `Publish`, KV adapter. |
| `handler.go` (+ test)       | `canal.EventHandler`: `OnGTID`, `OnRow`, `OnXID`, etc. |
| `doc.go`                    | Package-level doc.                                  |
| `config.example.json`       | Runnable example config.                            |

The authoritative design record is preserved at
[`docs/superpowers/specs/2026-04-23-cdc-thin-wire-design.md`](docs/superpowers/specs/2026-04-23-cdc-thin-wire-design.md)
for archaeological reference; the README you're reading is the
canonical developer-facing source going forward.

---

## Development

```bash
go test ./...             # unit tests (message, config, checkpoint)
go test -race ./...       # include the nats/handler tests with race detector
go vet ./...              # static analysis
gofmt -l .                # formatting check
```

All tests are self-contained. `nats_test.go` spins up an embedded
JetStream server on `127.0.0.1:0`, so no external NATS is needed to
verify the publish and dedup paths.

### Extending

- Body fields are stable; headers are the safe extension surface. If a
  consumer needs schema version, transaction origin, or routing hints,
  add them as `X-CDC-*` headers.
- To add a new canal callback (e.g. DDL publishing), modify
  `handler.go` and add a test alongside `handler_test.go`. Keep the
  port interfaces (`publisherPort`, `checkpointPort`, `gtidSource`)
  narrow — they're the reason tests don't need real canal/NATS.
- Changing the body JSON shape means changing every consumer. Prefer
  header additions.

---

## Operational notes

- **Backpressure.** Publish is synchronous; if NATS lags, canal lags,
  and if canal lags long enough the binlog retention window on MySQL
  becomes a hard limit.
- **Retention.** JetStream retention should be ≤ MySQL binlog
  retention. A stream that outlives the binlog it mirrors has no
  recovery path if a consumer falls further behind than the stream's
  `max_age`.
- **No DLQ.** Any error halts the process. Restart it after the
  condition clears; dedup makes duplicate publishes on replay safe.
- **`log_level=debug`** surfaces per-event logging useful for
  diagnosing schema mismatches, rotations, or dedup hits.

### Rate limiting the initial dump

The Docker image ships a small `pv`-based wrapper at
`/usr/local/bin/mysqldump` that caps the cold-start dump's stdout
throughput. This trades dump duration for predictable, low CPU/RAM
on both the source MySQL server and this process — useful when the
initial snapshot would otherwise saturate a shared MySQL.

| Env var         | Default        | Notes                                                  |
|-----------------|----------------|--------------------------------------------------------|
| `DUMP_RATE`     | `5m`           | `pv -L` value: `5m`, `500k`, `1g`. Set `0` to disable. |
| `MYSQLDUMP_BIN` | `/usr/bin/mysqldump` | Underlying dumper. Absolute path required (the wrapper itself is installed at `/usr/local/bin/mysqldump`, so a bare name would recurse). Override only if you bake in a different client. |

Examples:

```bash
# Default (5 MB/s cap)
docker run ... ghcr.io/xcono/mysql-nats:latest -config /etc/mysql-nats/config.json

# Slower — 1 MB/s, for fragile sources
docker run -e DUMP_RATE=1m ... ghcr.io/xcono/mysql-nats:latest ...

# Disable throttling (fall back to raw mysqldump speed)
docker run -e DUMP_RATE=0 ...
```

The wrapper only affects the cold-start dump phase. Once canal
transitions to binlog tail, it is no longer in the path.

---

## Not in scope

- DDL publishing. `OnDDL` logs the statement and clears cached GTID;
  no message is emitted.
- Standalone NATS mode. Embedded only. Adding standalone is a
  configuration question; the wiring is simple but deliberately
  declined to keep the single-purpose invariant.
- Split-by-bytes. One row = one message. Pathological oversized rows
  exceeding NATS max payload halt the pipeline (fail-stop).
- `actor.Subscriber` integration. This is a standalone binary; a
  consumer that wants actor-style cursor-based replay writes its own
  subscriber over NATS.
- Multi-source / multi-tenant topology. One bus, one MySQL, one
  firehose.

---

## License

Matches the parent repository. See the top-level project for details.
