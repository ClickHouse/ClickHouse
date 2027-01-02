#!/usr/bin/env bash
# Tags: no-fasttest, linux
# Tag no-fasttest: starts a separate server process.
# Tag linux: reads `/proc/<pid>/status`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `clickhouse server --daemon` changes the current directory before it reads the config and opens the
# pid and log files, so relative `--config-file`, `--pid-file`, `--log-file` and `--errorlog-file`
# must be resolved against the directory the server was started from. `logger.stderr` and
# `logger.stdout` have no option of their own and are passed through `argsToConfig` after `--`, but the
# daemon opens them after the same `chdir`, so they are checked here too.
# https://github.com/ClickHouse/ClickHouse/issues/43170

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_05261"
rm -rf "$work"
mkdir -p "$work/conf" "$work/run" "$work/data"

current_pid_file=""
server_pid=""
watchdog_pid=""
cleanup()
{
    if [ -z "$server_pid" ] && [ -n "$current_pid_file" ] && [ -f "$current_pid_file" ]; then
        server_pid=$(cat "$current_pid_file" 2>/dev/null)
    fi
    [ -n "$watchdog_pid" ] && kill -9 "$watchdog_pid" 2>/dev/null
    [ -n "$server_pid" ] && kill -9 "$server_pid" 2>/dev/null
    rm -rf "$work"
}
trap cleanup EXIT

# The ports are picked by the kernel, so parallel runs do not collide. The test never connects to them.
cat > "$work/conf/config.xml" <<EOF
<clickhouse>
    <logger><level>information</level><console>0</console></logger>
    <listen_host>127.0.0.1</listen_host>
    <tcp_port>0</tcp_port>
    <path>$work/data/</path>
    <tmp_path>$work/data/tmp/</tmp_path>
    <user_files_path>$work/data/user_files/</user_files_path>
    <users><default><no_password/><profile>default</profile><quota>default</quota>
        <networks><ip>::/0</ip></networks></default></users>
    <profiles><default></default></profiles>
    <quotas><default></default></quotas>
</clickhouse>
EOF

# The daemon is reparented, so after it exits it stays a zombie until its new parent reaps it, and then
# `/proc/<pid>` disappears. A process whose state cannot be read is gone, not running.
is_running()
{
    local state
    state=$(awk '/^State:/ { print $2 }' "/proc/$1/status" 2>/dev/null)
    [ -n "$state" ] && [ "$state" != "Z" ] && [ "$state" != "X" ]
}

# The pid file holds the pid of the server, but `--daemon` also starts a watchdog, the parent of the server,
# which keeps writing to the log files after the server has exited. Wait for it too, or the cleanup
# races with it.
parent_pid()
{
    awk '/^PPid:/ { print $2 }' "/proc/$1/status" 2>/dev/null
}

wait_stopped()
{
    for _ in {1..600}; do
        is_running "$1" || return 0
        sleep 0.1
    done
    return 1
}

run_daemon_case()
{
    local label="$1"
    local expected_log="$2"
    local expected_files="$3"
    shift 3

    local pid_file="server.pid"
    current_pid_file="$work/run/$pid_file"
    server_pid=""
    watchdog_pid=""
    rm -f "$current_pid_file"

    cd "$work/run" || exit 1
    if ! $CLICKHOUSE_BINARY server --daemon -C ../conf/config.xml -P "$pid_file" "$@" >/dev/null 2>&1; then
        echo "$label: server failed to launch"
        exit 1
    fi

    for _ in {1..600}; do
        grep -q 'Ready for connections' "$expected_log" 2>/dev/null && break
        sleep 0.1
    done

    if ! grep -q 'Ready for connections' "$expected_log" 2>/dev/null; then
        echo "$label: server did not start"
        exit 1
    fi

    for path in $expected_files; do
        if [ -f "$path" ]; then
            echo "$label: created $(basename "$path")"
        else
            echo "$label: missing $path"
            exit 1
        fi
    done

    server_pid=$(cat "$current_pid_file" 2>/dev/null)
    if [ -n "$server_pid" ] && is_running "$server_pid"; then
        echo "$label: pid file ok"
        watchdog_pid=$(parent_pid "$server_pid")
        if [ -z "$watchdog_pid" ] || [ "$watchdog_pid" -le 1 ]; then
            watchdog_pid=""
        fi
    else
        echo "$label: pid file does not point to the running server"
        exit 1
    fi

    kill -TERM "$server_pid"
    if ! wait_stopped "$server_pid"; then
        echo "$label: server did not stop"
        exit 1
    fi
    if [ -n "$watchdog_pid" ] && ! wait_stopped "$watchdog_pid"; then
        echo "$label: watchdog did not stop"
        exit 1
    fi

    server_pid=""
    watchdog_pid=""
    current_pid_file=""
    echo "$label: stopped"
}

# 1. Plain relative filenames (`-L log`), plus `-E`, `--logger.stderr`, `--logger.stdout`, and `../` in `-C`.
run_daemon_case "plain" \
    "$work/run/server.log" \
    "$work/run/server.log $work/run/server.err.log $work/run/stderr.log $work/run/stdout.log" \
    -L server.log -E server.err.log -- --logger.stderr=stderr.log --logger.stdout=stdout.log

# 2. Relative path in a subdirectory that does not exist yet (`-L logs/log`).
run_daemon_case "subdir" \
    "$work/run/logs/server.log" \
    "$work/run/logs/server.log $work/run/logs/stderr.log $work/run/logs/stdout.log" \
    -L logs/server.log

# 3. Relative path with `./` prefix (`-L ./log`).
run_daemon_case "dot" \
    "$work/run/dot.log" \
    "$work/run/dot.log" \
    -L ./dot.log
