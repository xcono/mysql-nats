#!/bin/bash
# Throttled wrapper around the Oracle MySQL mysqldump for canal's initial snapshot.
# pv enforces backpressure on the pipe so the source server only sends as fast
# as canal can drain — predictable CPU/RAM at the cost of speed.
#
# Env:
#   DUMP_RATE     pv -L value (e.g. 5m, 500k, 1g). "0" disables throttling. Default: 5m.
#   MYSQLDUMP_BIN underlying dumper binary. Absolute path required to avoid PATH
#                 recursion (the wrapper itself is /usr/local/bin/mysqldump).
#                 Default: /usr/bin/mysqldump.
set -eu
set -o pipefail

RATE="${DUMP_RATE:-5m}"
BIN="${MYSQLDUMP_BIN:-/usr/bin/mysqldump}"

if [ "$RATE" = "0" ]; then
    exec "$BIN" "$@"
fi

exec "$BIN" "$@" | pv -q -L "$RATE"
