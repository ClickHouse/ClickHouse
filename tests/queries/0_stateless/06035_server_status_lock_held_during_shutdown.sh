#!/usr/bin/env bash
# Tags: no-darwin, no-fasttest
# no-darwin: the server enables `fail_points_active` from its configuration only on Linux.
# no-fasttest: the server shutdown takes at least 20 s.

# The server holds the lock of `<path>/status` until its tables are shut down: `clickhouse-local` on the same path is
# refused while the server runs and while it shuts down, and is allowed after the server exits.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_status_lock"
rm -rf "$DIR"
mkdir -p "$DIR/data" "$DIR/log"

# With the failpoint, the 20 tables are shut down one at a time, 1 s each: the shutdown lasts at least 20 s.
$CLICKHOUSE_LOCAL --path "$DIR/data" --query "CREATE DATABASE d ENGINE = Atomic;
    $(for i in {1..20}; do echo "CREATE TABLE d.t$i (x UInt8) ENGINE = MergeTree ORDER BY x;"; done)" < /dev/null

cat > "$DIR/config.xml" <<EOF
<clickhouse>
    <logger>
        <level>information</level>
        <log>$DIR/log/server.log</log>
        <errorlog>$DIR/log/server.err.log</errorlog>
    </logger>
    <path>$DIR/data/</path>
    <!-- Any free port: nothing connects to this server. -->
    <tcp_port>0</tcp_port>
    <database_catalog_shutdown_table_concurrency>1</database_catalog_shutdown_table_concurrency>
    <fail_points_active>
        <database_catalog_shutdown_sleep_per_table/>
    </fail_points_active>
    <users><default><password></password><profile>default</profile><quota>default</quota></default></users>
    <profiles><default/></profiles>
    <quotas><default/></quotas>
</clickhouse>
EOF

PID=
function finish()
{
    [ -n "$PID" ] && kill -9 "$PID" 2>/dev/null
    wait
    rm -rf "$DIR"
}
trap finish EXIT

function wait_for_server_log()
{
    local deadline=$((SECONDS + $2))
    while [ $SECONDS -lt $deadline ]; do
        grep -q -F "$1" "$DIR/log/server.log" 2>/dev/null && return
        kill -0 "$PID" 2>/dev/null || break
        sleep 0.1
    done
    echo "No '$1' in the server log" >&2
    cat "$DIR/server.out" "$DIR/log/server.err.log" >&2
    exit 1
}

function probe()
{
    $CLICKHOUSE_LOCAL --path "$DIR/data" --query "SELECT 'not refused'" < /dev/null 2>&1 \
        | grep -o -m1 -e 'Another server instance in same directory is already running' -e 'not refused'
}

CLICKHOUSE_WATCHDOG_ENABLE=0 $CLICKHOUSE_BINARY server --config-file "$DIR/config.xml" > "$DIR/server.out" 2>&1 &
PID=$!
wait_for_server_log 'Ready for connections' 120
echo "running: $(probe)"

kill -TERM "$PID"
# Logged right before the global context is shut down.
wait_for_server_log 'Shutting down storages.' 60
echo "shutting down: $(probe)"
echo "server alive after the probe: $(kill -0 "$PID" 2>/dev/null && echo 1 || echo 0)"

wait "$PID"
echo "server exit status: $?"
PID=
echo "stopped: $(probe)"
