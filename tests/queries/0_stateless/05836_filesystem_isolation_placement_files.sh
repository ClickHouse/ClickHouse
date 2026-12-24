#!/usr/bin/env bash
# Tags: no-fasttest
# The container of the fast test is not privileged, so it does not allow the namespaces of the isolation.

# A server with `filesystem_isolation` keeps the files of `placement` readable: `PlacementInfo` reads the availability
# zone and the region from them after the filesystem is isolated. Without them the availability zone is empty, and the
# distributed cache client, Keeper and SharedMergeTree run as if there was none. The directory of each file is
# mounted, so that a file the node agent writes again is visible. An empty path is no file, so nothing is mounted for
# it: not the working directory, which a relative path is resolved against.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

EXPECTED="files: started
files: availability zone: test-zone-a
files: region: test-region-a
files: zone directory visible: 1
files: region directory visible: 1
empty_paths: started
empty_paths: working directory visible: 0
in_tmp: started
in_tmp: availability zone: test-zone-tmp
in_tmp: unrelated file in /tmp: hidden
in_tmp: /tmp is writable: yes"

# The configuration of the tests enables the isolation only where the container allows the namespaces: see
# `tests/config/install.sh`.
if [ "$($CLICKHOUSE_CLIENT --query "SELECT value FROM system.server_settings WHERE name = 'filesystem_isolation'")" != "enforce" ]; then
    echo "$EXPECTED"
    exit 0
fi

DIR="${CLICKHOUSE_TMP}/filesystem_isolation_placement_files"
rm -rf "$DIR"
mkdir -p "$DIR/zone-only" "$DIR/region-only" "$DIR/cwd"
DIR=$(cd "$DIR" && pwd -P)

# Each file in a directory of its own, outside every path the server is given otherwise, so that only a mount of that
# one directory makes the file readable.
echo "test-zone-a" > "$DIR/zone-only/node-zone"
echo "test-region-a" > "$DIR/region-only/node-region"
TMP_ZONE="/tmp/${CLICKHOUSE_DATABASE}_filesystem_isolation_node_zone"
TMP_UNRELATED="/tmp/${CLICKHOUSE_DATABASE}_filesystem_isolation_unrelated"
echo "test-zone-tmp" > "$TMP_ZONE"
touch "$TMP_UNRELATED"

PID=
function finish()
{
    [ -n "$PID" ] && kill "$PID" 2>/dev/null
    wait
    rm -f "$TMP_ZONE" "$TMP_UNRELATED"
}
trap finish EXIT

# Starts a server with the given `placement` section and waits until it is ready. Prints the log of the server.
function run_server()
{
    local name=$1 placement=$2
    local run="$DIR/$name"
    mkdir -p "$run/conf" "$run/log" "$run/data"

    cat > "$run/conf/config.xml" <<EOF
<clickhouse>
    <logger>
        <level>debug</level>
        <log>$run/log/server.log</log>
        <errorlog>$run/log/server.err.log</errorlog>
    </logger>
    <path>$run/data</path>
    <!-- Any free port: nothing connects to this server. -->
    <tcp_port>0</tcp_port>
    <filesystem_isolation>enforce</filesystem_isolation>
    <placement>
        <use_imds>false</use_imds>
        $placement
    </placement>
    <users><default><password></password><profile>default</profile><quota>default</quota></default></users>
    <profiles><default/></profiles>
    <quotas><default/></quotas>
</clickhouse>
EOF

    # From a working directory of its own, which nothing else makes visible.
    (cd "$DIR/cwd" && exec $CLICKHOUSE_BINARY server --config-file "$run/conf/config.xml") > "$run/server.out" 2>&1 &
    PID=$!

    for _ in {1..600}; do
        grep -q 'Ready for connections' "$run/log/server.log" 2>/dev/null && break
        kill -0 "$PID" 2>/dev/null || break
        sleep 0.1
    done

    if ! grep -q 'Ready for connections' "$run/log/server.log" 2>/dev/null || ! grep -q 'Isolated the filesystem' "$run/log/server.log"; then
        echo "$name: the server did not start with an isolated filesystem"
        cat "$run/server.out" "$run/log/server.err.log" >&2
        exit 1
    fi
    echo "$name: started"
}

# The server lists every mount as `<path> (<access>, <source>)`, with the path resolved, so the name followed by a
# space and a parenthesis is the directory itself.
function visible()
{
    case "$(grep -m1 'Only these paths are visible' "$DIR/$1/log/server.log")" in (*"$2 (read-only"*) echo 1;; (*) echo 0;; esac
}

function stop_server()
{
    kill "$PID" 2>/dev/null
    wait "$PID" 2>/dev/null
    PID=
}

run_server files "<availability_zone_from_file>$DIR/zone-only/node-zone</availability_zone_from_file>
        <region_from_file>$DIR/region-only/node-region</region_from_file>"
LOADED=$(grep -m1 'Loaded info: availability_zone: ' "$DIR/files/log/server.log")
echo "files: availability zone: $(echo "$LOADED" | sed -E 's/.*availability_zone: ([^,]*),.*/\1/')"
echo "files: region: $(echo "$LOADED" | sed -E 's/.*, region: //')"
echo "files: zone directory visible: $(visible files "$DIR/zone-only")"
echo "files: region directory visible: $(visible files "$DIR/region-only")"
stop_server

run_server "empty_paths" "<availability_zone_from_file></availability_zone_from_file>
        <region_from_file></region_from_file>"
echo "empty_paths: working directory visible: $(visible "empty_paths" "$DIR/cwd")"
stop_server

# A file directly in `/tmp` is visible on its own: the directory `/tmp` of the host would cover the private writable
# `/tmp` and expose the other files in it. A file that does not exist directly in `/` is not visible, and the server
# starts without it: the root directory cannot be visible.
run_server "in_tmp" "<availability_zone_from_file>$TMP_ZONE</availability_zone_from_file>
        <region_from_file>/${CLICKHOUSE_DATABASE}_filesystem_isolation_missing_region</region_from_file>"
echo "in_tmp: availability zone: $(grep -m1 'Loaded info: availability_zone: ' "$DIR/in_tmp/log/server.log" | sed -E 's/.*availability_zone: ([^,]*),.*/\1/')"
# With `CAP_SYS_ADMIN`, the supervisor stays outside of the namespaces, and its child, the init of the PID
# namespace, is inside. Otherwise that process is inside.
INSIDE=$PID
[ "$(cat "/proc/$PID/comm")" = clickhouse-isol ] && INSIDE=$(cut -d' ' -f1 "/proc/$PID/task/$PID/children")
echo "in_tmp: unrelated file in /tmp: $([ -e "/proc/$INSIDE/root$TMP_UNRELATED" ] && echo visible || echo hidden)"
echo "in_tmp: /tmp is writable: $(touch "/proc/$INSIDE/root/tmp/${CLICKHOUSE_DATABASE}_05836_write" 2>/dev/null && echo yes || echo no)"
