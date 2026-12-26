#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: requires failpoints.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A packet writer that throws MEMORY_LIMIT_EXCEEDED part-way must leave no byte of the packet in the stream, or
# close the connection: the client would read the exception that follows as the rest of the packet.
# The failpoints are enabled in listeners of this test, so they do not reach other queries.

work_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$work_dir"
mkdir -p "$work_dir"

echo '<clickhouse/>' > "$work_dir/default.xml"
cat > "$work_dir/chunked.xml" <<'EOF'
<clickhouse>
    <proto_caps>
        <send>chunked</send>
        <recv>chunked</recv>
    </proto_caps>
</clickhouse>
EOF

listener_pids=()
listener_fds=()

cleanup()
{
    for fd in "${listener_fds[@]}"; do
        exec {fd}>&-
    done
    for pid in "${listener_pids[@]}"; do
        kill "$pid" 2>/dev/null
        wait "$pid" 2>/dev/null
    done
    rm -rf "$work_dir"
}
trap cleanup EXIT

# Sets `port` to the port of a new listener with the config `$1.xml`.
start_listener()
{
    mkfifo "$work_dir/$1.stdin" "$work_dir/$1.stdout"
    exec {stdin_fd}<>"$work_dir/$1.stdin"
    exec {stdout_fd}<>"$work_dir/$1.stdout"
    $CLICKHOUSE_LOCAL --config-file="$work_dir/$1.xml" --path "$work_dir/$1" \
        --listen_host 127.0.0.1 --tcp_port 0 --http_port 0 --interactive \
        --query "SYSTEM START LISTEN QUERIES ALL; SELECT getServerPort('tcp_port') FORMAT TSV" \
        < "$work_dir/$1.stdin" > "$work_dir/$1.stdout" 2>/dev/null &
    listener_pids+=($!)
    listener_fds+=("$stdin_fd" "$stdout_fd")
    port=""
    read -t 60 -r port <&"$stdout_fd"
    [ -n "$port" ] || { echo "failed to read the port of the $1 listener"; exit 1; }
}

start_listener default
default_port=$port
start_listener chunked
chunked_port=$port

# The client gives the error code in parentheses. grep -a: a desynchronized response carries raw bytes.
codes()
{
    grep -aoE '\([A-Z_]+\)' | sort -u
}

run_cases()
{
    local client=("$@")
    local query_file="$work_dir/long_query.sql"

    failpoint() { "${client[@]}" --send_profile_events=0 -q "SYSTEM $1 FAILPOINT $2"; }

    # Log: the packet is still in the buffer, so it is rolled back and the real error is delivered.
    # The log line it carried never arrives, which shows that the failpoint fired.
    failpoint ENABLE tcp_handler_throw_memory_limit_in_log_packet
    "${client[@]}" --send_logs_level=error -q "SELECT * FROM table_that_does_not_exist" 2>&1 | codes
    "${client[@]}" --send_logs_level=error -q "SELECT * FROM table_that_does_not_exist" 2>&1 | grep -ac '<Error> executeQuery'
    failpoint DISABLE tcp_handler_throw_memory_limit_in_log_packet

    # Log, larger than the buffer: part of it has been sent, so the connection is closed instead of being
    # left out of sync, where the client would wait for the rest of the packet until the timeout.
    python3 -c "print('SELECT * FROM nonexistent_' + 'x' * 2000000)" > "$query_file"
    failpoint ENABLE tcp_handler_throw_memory_limit_after_log_flush
    "${client[@]}" --send_logs_level=error --max_query_size=100000000 --receive_timeout=30 \
        --queries-file "$query_file" 2>&1 | codes

    # With compression the socket buffer holds only the compressed packet, so it is rolled back.
    "${client[@]}" --compression=1 --send_logs_level=error --max_query_size=100000000 --receive_timeout=30 \
        --queries-file "$query_file" 2>&1 | codes
    "${client[@]}" --compression=1 --send_logs_level=error --max_query_size=100000000 --receive_timeout=30 \
        --queries-file "$query_file" 2>&1 | grep -ac '<Error> executeQuery'
    failpoint DISABLE tcp_handler_throw_memory_limit_after_log_flush

    for packet in data totals extremes profile_events; do
        failpoint ENABLE "tcp_handler_throw_memory_limit_in_${packet}_packet"
        echo "$packet"
        "${client[@]}" --receive_timeout=30 -q "
            SELECT number % 2 AS k, count() FROM numbers(10) GROUP BY k WITH TOTALS ORDER BY k SETTINGS extremes = 1
        " 2>&1 | codes
        failpoint DISABLE "tcp_handler_throw_memory_limit_in_${packet}_packet"
    done

    # TableColumns comes before the data of INSERT, and input() reaches it through the query pipeline.
    "${client[@]}" -q "CREATE TABLE insert_handshake (a UInt64, b UInt64 DEFAULT a + 1) ENGINE = Memory"
    failpoint ENABLE tcp_handler_throw_memory_limit_in_table_columns_packet
    echo '1' | "${client[@]}" --receive_timeout=30 -q "INSERT INTO insert_handshake (a) FORMAT CSV" 2>&1 | codes
    echo '1' | "${client[@]}" --receive_timeout=30 -q \
        "INSERT INTO insert_handshake (a) SELECT * FROM input('a UInt64') FORMAT CSV" 2>&1 | codes
    failpoint DISABLE tcp_handler_throw_memory_limit_in_table_columns_packet
    "${client[@]}" -q "SELECT 'after', count() FROM insert_handshake"
    "${client[@]}" -q "DROP TABLE insert_handshake"
}

echo "default"
run_cases "$CLICKHOUSE_CLIENT_BINARY" --host 127.0.0.1 --port "$default_port"
echo "chunked"
run_cases "$CLICKHOUSE_CLIENT_BINARY" --host 127.0.0.1 --port "$chunked_port" --proto_caps chunked
