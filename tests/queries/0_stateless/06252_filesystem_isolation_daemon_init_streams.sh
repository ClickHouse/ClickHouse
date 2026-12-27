#!/usr/bin/env bash
# Tags: no-fasttest
# The container of the fast test is not privileged, so it does not allow the namespaces of the isolation.

# With `--daemon` and the isolation, the init of the PID namespace releases the original stdout and stderr while the
# server, in the same mount namespace, changes the root with `pivot_root`, so the init must not open `/dev/null` by
# its path then. Its stdout and stderr are the `/dev/null` of its stdin, opened before the isolation, in the original
# mount namespace: on the same mount.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

EXPECTED="start: done
streams of the init: the /dev/null of stdin
stop: done"

# The configuration of the tests enables the isolation only where the container allows the namespaces: see
# `tests/config/install.sh`. The supervisor and the init are used with `CAP_SYS_ADMIN` (bit 21); the init is not
# dumpable, so its descriptors are visible only with `CAP_SYS_PTRACE` (bit 19).
CAPS=$((16#$(awk '$1 == "CapEff:" { print $2 }' /proc/self/status)))
if [ "$($CLICKHOUSE_CLIENT --query "SELECT value FROM system.server_settings WHERE name = 'filesystem_isolation'")" != "enforce" ] \
    || ! (( (CAPS >> 21) & 1 )) || ! (( (CAPS >> 19) & 1 )); then
    echo "$EXPECTED"
    exit 0
fi

DIR="${CLICKHOUSE_TMP}/filesystem_isolation_daemon_init_streams"
rm -rf "$DIR"
mkdir -p "$DIR/conf" "$DIR/data" "$DIR/log" "$DIR/run"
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
    <filesystem_isolation>enforce</filesystem_isolation>
    <users><default><password></password><profile>default</profile><quota>default</quota></default></users>
    <profiles><default/></profiles>
    <quotas><default/></quotas>
</clickhouse>
EOF

PID=
function finish()
{
    [ -n "$PID" ] && kill -9 "$PID" 2>/dev/null
}
trap finish EXIT

# To a pipe: the daemon keeps a regular file. The pipeline ends when every process has released the pipe.
CLICKHOUSE_WATCHDOG_ENABLE=0 $CLICKHOUSE_BINARY server --daemon --config-file "$DIR/conf/config.xml" \
    --pid-file "$DIR/run/clickhouse-server.pid" 2>&1 | timeout 120 cat > "$DIR/server.out"
STATUS=("${PIPESTATUS[@]}")
PID=$(cat "$DIR/run/clickhouse-server.pid" 2>/dev/null)
for _ in {1..600}; do
    grep -q 'Ready for connections' "$DIR/log/server.log" 2>/dev/null && break
    sleep 0.1
done
if [ "${STATUS[0]}" != 0 ] || [ "${STATUS[1]}" != 0 ] || [ -z "$PID" ] \
    || ! grep -q 'Ready for connections' "$DIR/log/server.log" 2>/dev/null || ! grep -q 'Isolated the filesystem' "$DIR/log/server.log"; then
    echo "start: failed (${STATUS[*]})"
    cat "$DIR/server.out" "$DIR/log/server.err.log" >&2
    exit 1
fi
echo "start: done"

# The supervisor in the pid file stays outside of the namespaces; its child is the init.
INIT=$(cut -d' ' -f1 "/proc/$PID/task/$PID/children")
function mount_id() { awk '$1 == "mnt_id:" { print $2 }' "/proc/$INIT/fdinfo/$1" 2>/dev/null; }
M0=$(mount_id 0); M1=$(mount_id 1); M2=$(mount_id 2)
if [ "$(cat "/proc/$INIT/comm" 2>/dev/null)" = clickhouse-init ] && [ -n "$M0" ] && [ "$M1" = "$M0" ] && [ "$M2" = "$M0" ] \
    && [ "$(readlink "/proc/$INIT/fd/1")" = /dev/null ] && [ "$(readlink "/proc/$INIT/fd/2")" = /dev/null ]; then
    echo "streams of the init: the /dev/null of stdin"
else
    echo "streams of the init: mounts $M0 $M1 $M2, $(readlink "/proc/$INIT/fd/1") $(readlink "/proc/$INIT/fd/2")"
fi

# `--do-not-kill`: only `SIGTERM`, never `SIGKILL`. It ends when the supervisor removes the pid file.
if $CLICKHOUSE_BINARY stop --prefix / --pid-path "$DIR/run" --max-tries 60 --do-not-kill > "$DIR/stop.out" 2>&1; then
    echo "stop: done"
    PID=
else
    echo "stop: failed"
    tail -n 3 "$DIR/stop.out"
fi
