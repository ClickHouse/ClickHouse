#!/usr/bin/env bash
# Runs the server: starts it without a configuration file in an empty directory, queries it over
# HTTP and over the native protocol, stops it with `SYSTEM SHUTDOWN`, and starts it again on the
# data that it has left, this time with its options: a configuration file, a log file and a pid file.
# Then it does the same with `--daemon`.
#
# The server is the only program of the binary that listens: what it does at startup, the accept
# loops of its protocols and its shutdown are on no path that `clickhouse-local` takes.
#
# Usage: server.sh <work dir on the host> <the same dir as the binary sees it> <command...>
#   Linux: server.sh /tmp/w /tmp/w clickhouse
#   Wine:  server.sh /tmp/w "$(winepath -w /tmp/w)" wine /path/to/clickhouse.exe
#
# The command must not depend on the current directory: the server is run in the work dir, where
# it keeps its data.

set -eu

work_dir=$1
binary_dir=$2
shift 2
command=("$@")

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

# Without the watchdog, which only Linux has. There `SYSTEM SHUTDOWN` signals the process group of the
# server, which the watchdog is in: it exits with the number of the signal, and it passes the signal on
# to the server, which takes a second signal for a request to exit at once.
export CLICKHOUSE_WATCHDOG_ENABLE=0

rm -rf "$work_dir"
mkdir -p "$work_dir"
cd "$work_dir"

server_pid=

# Starts the server with the given arguments and waits until it answers.
start_server()
{
    # In a session of its own: on Linux, `SYSTEM SHUTDOWN` signals the process group of the server.
    setsid "${command[@]}" server "$@" >> server.log 2>&1 &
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

# The output of a query, without the carriage returns that end the lines on Windows.
query()
{
    local out
    out=$("${command[@]}" client "${client_options[@]}" --query "$1") || return 1
    printf '%s\n' "${out//$'\r'/}"
}

failures=0

fail()
{
    echo "FAILED: $1"
    failures=$((failures + 1))
}

check()
{
    local name=$1 expected=$2 actual=$3
    if [ "$actual" != "$expected" ]
    then
        fail "$name: expected '$expected', got '$actual'"
    fi
}

shutdown_server()
{
    if ! "${command[@]}" client "${client_options[@]}" --query "SYSTEM SHUTDOWN"
    then
        echo "FAILED: SYSTEM SHUTDOWN"
        return 1
    fi
    wait_for_server
}

# Runs `server --daemon` with the given arguments: the process that was started (the launcher), which exits
# when the daemon has initialized, or when the daemon has exited before that. Leaves the output in
# `launcher.log` and the exit code in `launcher.status`.
#
# The output is a file and not a pipe. The daemon must not keep the standard streams of the launcher, or
# the reader of a pipe would wait for as long as the daemon runs, but that cannot be checked under Wine:
# a process of Wine keeps the descriptors that it was started with, whatever the program does with its
# handles. It is checked on Windows itself.
run_daemon_launcher()
{
    local code=0
    timeout "$timeout" "${command[@]}" server --daemon "$@" > launcher.log 2>&1 || code=$?
    echo "$code" > launcher.status
}

# With `--daemon`, the process that was started returns when the server has initialized, and the server
# stays in the background, on the data in the directory where it was started.
run_daemon()
{
    # The files of stderr and stdout are opened before the directory of the log is created.
    mkdir -p daemon

    run_daemon_launcher --config-file="$binary_dir/config.xml" --log-file="$binary_dir/daemon/server.log" --pid-file="$binary_dir/daemon/server.pid"
    if [ "$(cat launcher.status)" != 0 ]
    then
        echo "FAILED: 'server --daemon' has exited with the code $(cat launcher.status):"
        cat launcher.log
        return 1
    fi

    # It has initialized, which is not yet the same as listening.
    local deadline=$((SECONDS + timeout))
    until [ "$(curl --silent --max-time 5 "http://127.0.0.1:$http_port/ping")" = "Ok." ]
    do
        if [ "$SECONDS" -ge "$deadline" ]
        then
            echo "FAILED: the daemon has not started in $timeout seconds"
            return 1
        fi
        sleep 0.5
    done

    check "the table in the daemon" $'1000\t499500' "$(query "SELECT count(), sum(x) FROM t")"
    [ -s daemon/server.pid ] || fail "the daemon has no pid file"
    [ -s daemon/server.log ] || fail "the daemon has no log"
    # With a log file, the daemon writes its stderr and stdout to files next to it.
    [ -e daemon/stderr.log ] || fail "the daemon has no file of stderr"
    [ -e daemon/stdout.log ] || fail "the daemon has no file of stdout"

    if ! "${command[@]}" client "${client_options[@]}" --query "SYSTEM SHUTDOWN"
    then
        echo "FAILED: SYSTEM SHUTDOWN of the daemon"
        return 1
    fi
    # The server removes its pid file when it exits.
    deadline=$((SECONDS + timeout))
    while [ -e daemon/server.pid ]
    do
        if [ "$SECONDS" -ge "$deadline" ]
        then
            echo "FAILED: the daemon has not stopped in $timeout seconds"
            return 1
        fi
        sleep 0.5
    done

    # An error at startup is shown by the process that was started, which exits with the code of the daemon.
    run_daemon_launcher --config-file="$binary_dir/no-such-config.xml"
    if [ "$(cat launcher.status)" = 0 ]
    then
        fail "'server --daemon' with a configuration file that does not exist has exited with 0"
    fi
    if ! grep -q -F "no-such-config.xml" launcher.log
    then
        fail "'server --daemon' has not shown the error about the configuration file: $(cat launcher.log)"
    fi
}

# `set -e` has no effect in a function that is called as a condition, so every step that the next
# ones depend on is checked explicitly.
run()
{
    # The options of the server are options, and not arguments that it ignores: with `--version` it prints
    # the version and exits, and does not start. (Poco takes options in the style of Windows, `/version`,
    # on the platforms that are not Unix, unless it is told not to.)
    local version
    if ! version=$(timeout "$timeout" "${command[@]}" server --version 2>&1)
    then
        echo "FAILED: 'server --version' has failed or has not exited: $version"
        return 1
    fi
    case "$version" in
        *"server version"*) ;;
        *) fail "'server --version' has printed: $version" ;;
    esac

    # Without a configuration file: the settings that differ from the built-in ones are given as arguments.
    start_server -- --tcp_port="$tcp_port" --http_port="$http_port" --mysql_port="$mysql_port" --postgresql_port="$postgresql_port" \
        --listen_host=127.0.0.1 --send_crash_reports.enabled=0 || return 1

    check "a query over HTTP" "1" \
        "$(curl --silent --show-error --max-time 60 "http://127.0.0.1:$http_port/?query=SELECT%201")"

    # Set the default ports in the config. With no explicit port or TLS mode, the client probes
    # both ports with `Socket::select`. A numeric host gives each port just one address to try,
    # so the wait uses the full connection timeout, which exceeds a signed 32-bit count of seconds.
    cat > probe.xml << EOF
<clickhouse>
    <tcp_port>$tcp_port</tcp_port>
    <tcp_port_secure>29420</tcp_port_secure>
</clickhouse>
EOF
    local result
    result=$(timeout "$timeout" "${command[@]}" client --config-file="$binary_dir/probe.xml" --host=127.0.0.1 \
        --connect_timeout=3000000000 --tcp_keep_alive_timeout=0 --query "SELECT 1") || return 1
    check "automatic port selection with a large timeout" "1" "${result//$'\r'/}"

    check "queries over the native protocol" $'1000\t499500' \
        "$(query "
            CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
            INSERT INTO t SELECT number FROM numbers(1000);
            SELECT count(), sum(x) FROM t")"

    # The server is a client of itself here.
    check "a query to itself" "1000" "$(query "SELECT count() FROM remote('127.0.0.1:$tcp_port', default.t)")"

    shutdown_server || return 1

    # With a configuration file, a log file and a pid file, by the paths as the binary sees them. On Windows
    # these are paths with a drive and with backslashes, and the name of the preprocessed configuration is
    # made of such a path: when that name was still a path, the server wrote the preprocessed configuration
    # over the configuration file, and then failed to start.
    cat > config.xml << EOF
<clickhouse>
    <logger>
        <level>trace</level>
        <console>true</console>
    </logger>

    <tcp_port>$tcp_port</tcp_port>
    <http_port>$http_port</http_port>
    <listen_host>127.0.0.1</listen_host>

    <path>./</path>

    <users>
        <default>
            <password></password>
            <networks>
                <ip>::/0</ip>
            </networks>
            <profile>default</profile>
            <quota>default</quota>
        </default>
    </users>
    <profiles>
        <default/>
    </profiles>
    <quotas>
        <default/>
    </quotas>
</clickhouse>
EOF
    cp config.xml config.xml.orig

    start_server --config-file="$binary_dir/config.xml" --log-file="$binary_dir/log/server.log" --pid-file="$binary_dir/server.pid" || return 1

    check "the table after a restart" $'1000\t499500' "$(query "SELECT count(), sum(x) FROM t")"

    [ -s log/server.log ] || fail "no log file of --log-file"
    [ -s server.pid ] || fail "no pid file of --pid-file"
    [ -s preprocessed_configs/config.xml ] || fail "no preprocessed configuration in its directory"
    cmp --silent config.xml config.xml.orig || fail "the configuration file is not what it was"

    shutdown_server || return 1

    [ ! -e server.pid ] || fail "the pid file is not removed"

    run_daemon || return 1

    [ "$failures" -eq 0 ]
}

if run
then
    echo "OK"
else
    # It still runs if a step has failed while it was up.
    if [ -n "$server_pid" ]
    then
        kill -9 "$server_pid" 2> /dev/null || true
    fi
    # And so does the daemon, which is not a process of this shell.
    "${command[@]}" client "${client_options[@]}" --query "SYSTEM KILL" > /dev/null 2>&1 || true
    echo "The log of the server:"
    cat server.log
    if [ -e daemon/server.log ]
    then
        echo "The log of the daemon:"
        cat daemon/server.log
    fi
    exit 1
fi
