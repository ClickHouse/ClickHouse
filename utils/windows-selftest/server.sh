#!/usr/bin/env bash
# Runs the server: starts it without a configuration file in an empty directory, queries it over
# HTTP and over the native protocol, stops it with `SYSTEM SHUTDOWN`, and starts it again on the
# data that it has left.
#
# The server is the only program of the binary that listens: what it does at startup, the accept
# loops of its protocols and its shutdown are on no path that `clickhouse-local` takes.
#
# Usage: server.sh <work dir> <command...>
#   Linux: server.sh /tmp/w clickhouse
#   Wine:  server.sh /tmp/w wine /path/to/clickhouse.exe
#
# The command must not depend on the current directory: the server is run in the work dir, where
# it keeps its data.

set -eu

work_dir=$1
shift

# Not the default ports, which another server on the host may hold.
tcp_port=29417
http_port=28417
mysql_port=29418
postgresql_port=29419

# How long the server may take to start or to stop, in seconds.
timeout=300

# What every client is run with. Without the keepalive timeout: with it, a connection sets the option
# `TCP_KEEPIDLE` on its socket, which Windows has, and which Wine fails with "Protocol not available",
# because the only socket option of TCP that it implements is `TCP_NODELAY`. The setting is passed with
# the query as well, so it is also for the connection of the server to itself.
client_options=(--port "$tcp_port" --tcp_keep_alive_timeout 0)

rm -rf "$work_dir"
mkdir -p "$work_dir"
cd "$work_dir"

server_pid=

start_server()
{
    # In a session of its own: on Linux, `SYSTEM SHUTDOWN` signals the process group of the server.
    # Without the watchdog, which is a process of Linux that would exit with the number of that signal.
    CLICKHOUSE_WATCHDOG_ENABLE=0 setsid "$@" server -- --tcp_port="$tcp_port" --http_port="$http_port" --mysql_port="$mysql_port" --postgresql_port="$postgresql_port" \
        --listen_host=127.0.0.1 --send_crash_reports.enabled=0 >> server.log 2>&1 &
    server_pid=$!

    local deadline=$((SECONDS + timeout))
    until [ "$(curl --silent --max-time 5 "http://127.0.0.1:$http_port/ping")" = "Ok." ]
    do
        if ! kill -0 "$server_pid" 2> /dev/null
        then
            echo "FAILED: the server has exited at startup"
            return 1
        fi
        if [ "$SECONDS" -ge "$deadline" ]
        then
            echo "FAILED: the server has not started in $timeout seconds"
            return 1
        fi
        sleep 0.5
    done
}

# Waits for the server to exit and checks that it has exited with 0.
wait_for_server()
{
    local deadline=$((SECONDS + timeout))
    while kill -0 "$server_pid" 2> /dev/null
    do
        if [ "$SECONDS" -ge "$deadline" ]
        then
            echo "FAILED: the server has not stopped in $timeout seconds"
            return 1
        fi
        sleep 0.5
    done

    local code=0
    wait "$server_pid" || code=$?
    server_pid=
    if [ "$code" -ne 0 ]
    then
        echo "FAILED: the server has exited with the code $code"
        return 1
    fi
}

# The output of the query, without the carriage returns that end the lines on Windows.
client()
{
    local out
    out=$("$@") || return 1
    printf '%s\n' "${out//$'\r'/}"
}

failures=0

check()
{
    local name=$1 expected=$2 actual=$3
    if [ "$actual" != "$expected" ]
    then
        echo "FAILED: $name: expected '$expected', got '$actual'"
        failures=$((failures + 1))
    fi
}

shutdown_server()
{
    if ! "$@" client "${client_options[@]}" --query "SYSTEM SHUTDOWN"
    then
        echo "FAILED: SYSTEM SHUTDOWN"
        return 1
    fi
    wait_for_server
}

# `set -e` has no effect in a function that is called as a condition, so every step that the next
# ones depend on is checked explicitly.
run()
{
    # The options of the server are options, and not arguments that it ignores: with `--version` it prints
    # the version and exits, and does not start. (Poco takes options in the style of Windows, `/version`,
    # on the platforms that are not Unix, unless it is told not to.)
    local version
    if ! version=$(timeout "$timeout" "$@" server --version 2>&1)
    then
        echo "FAILED: 'server --version' has failed or has not exited: $version"
        return 1
    fi
    case "$version" in
        *"server version"*) ;;
        *)
            echo "FAILED: 'server --version' has printed: $version"
            failures=$((failures + 1))
            ;;
    esac

    start_server "$@" || return 1

    check "a query over HTTP" "1" \
        "$(curl --silent --show-error --max-time 60 "http://127.0.0.1:$http_port/?query=SELECT%201")"

    check "queries over the native protocol" $'1000\t499500' \
        "$(client "$@" client "${client_options[@]}" --query "
            CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
            INSERT INTO t SELECT number FROM numbers(1000);
            SELECT count(), sum(x) FROM t")"

    # The server is a client of itself here.
    check "a query to itself" "1000" \
        "$(client "$@" client "${client_options[@]}" --query "SELECT count() FROM remote('127.0.0.1:$tcp_port', default.t)")"

    shutdown_server "$@" || return 1

    start_server "$@" || return 1

    check "the table after a restart" $'1000\t499500' \
        "$(client "$@" client "${client_options[@]}" --query "SELECT count(), sum(x) FROM t")"

    shutdown_server "$@" || return 1

    [ "$failures" -eq 0 ]
}

if run "$@"
then
    echo "OK"
else
    # It still runs if a step has failed while it was up.
    if [ -n "$server_pid" ]
    then
        kill -9 "$server_pid" 2> /dev/null || true
    fi
    echo "The log of the server:"
    cat server.log
    exit 1
fi
