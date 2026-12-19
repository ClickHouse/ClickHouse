#!/usr/bin/env bash
# Tags: no-fasttest
# The test starts its own servers.

# Where the container allows the namespaces, a server with `filesystem_isolation` isolates its filesystem. Otherwise,
# as in a default Docker container, `best_effort` (the default configuration) starts without the isolation and logs a
# warning, and `enforce` refuses to start.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The same probes as `tests/config/install.sh`.
if unshare --mount --pid --fork --mount-proc true 2>/dev/null || unshare --user --map-root-user --mount true 2>/dev/null; then
    allowed=1
else
    allowed=0
fi

PID=
function finish()
{
    [ -n "$PID" ] && kill "$PID" 2>/dev/null
    wait
}
trap finish EXIT

# Starts a server with the given mode in `$DIR` and waits until it is ready or exits.
function start_server()
{
    DIR="${CLICKHOUSE_TMP}/filesystem_isolation_$1"
    rm -rf "$DIR"
    mkdir -p "$DIR/conf" "$DIR/data" "$DIR/log"
    DIR=$(cd "$DIR" && pwd -P)
    cat > "$DIR/conf/config.xml" <<EOF
<clickhouse>
    <logger>
        <level>information</level>
        <log>$DIR/log/server.log</log>
        <errorlog>$DIR/log/server.err.log</errorlog>
    </logger>
    <path>$DIR/data/</path>
    <!-- Any free port: nothing connects to this server. -->
    <tcp_port>0</tcp_port>
    <filesystem_isolation>$1</filesystem_isolation>
    <users><default><password></password><profile>default</profile><quota>default</quota></default></users>
    <profiles><default/></profiles>
    <quotas><default/></quotas>
</clickhouse>
EOF
    $CLICKHOUSE_BINARY server --config-file "$DIR/conf/config.xml" > "$DIR/server.out" 2>&1 &
    PID=$!
    for _ in {1..600}; do
        grep -q 'Ready for connections' "$DIR/log/server.log" 2>/dev/null && return
        kill -0 "$PID" 2>/dev/null || break
        sleep 0.1
    done
    kill "$PID" 2>/dev/null
    wait "$PID"
    PID=
}

function stop_server()
{
    kill "$PID"
    wait "$PID"
    PID=
}

start_server best_effort
if ! grep -q 'Ready for connections' "$DIR/log/server.log" 2>/dev/null; then
    echo "best_effort: did not start"
    cat "$DIR/server.out" "$DIR/log/server.err.log" >&2
elif (( allowed )); then
    grep -q 'Isolated the filesystem' "$DIR/log/server.log" && echo "best_effort: as the container allows" || echo "best_effort: not isolated"
else
    grep -q 'is set to `best_effort`, but the filesystem cannot be isolated: .*The server is running without the isolation' "$DIR/log/server.log" \
        && echo "best_effort: as the container allows" || echo "best_effort: no warning"
fi
[ -n "$PID" ] && stop_server

start_server enforce
if (( allowed )); then
    grep -q 'Isolated the filesystem' "$DIR/log/server.log" 2>/dev/null && echo "enforce: as the container allows" || echo "enforce: not isolated"
    [ -n "$PID" ] && stop_server
elif [ -n "$PID" ]; then
    echo "enforce: started without the isolation"
    stop_server
else
    grep -q 'Cannot isolate the filesystem: .*Set the `filesystem_isolation` server setting to `best_effort` or `disabled`' \
        "$DIR/server.out" "$DIR/log/server.log" "$DIR/log/server.err.log" 2>/dev/null \
        && echo "enforce: as the container allows" || { echo "enforce: refused without the expected error"; cat "$DIR/server.out" >&2; }
fi
