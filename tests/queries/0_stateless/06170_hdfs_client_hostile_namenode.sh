#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the HDFS client is not built in the Fast test build

# The HDFS client of ClickHouse against a fake namenode that sends malformed responses, see helpers/fake_hdfs_namenode.py.
# Each malformed response fails the query with an error instead of a hang, and a frame size that the namenode declares
# but does not send is not allocated.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$WORK_DIR"

SERVER_PID=
cleanup()
{
    [ -n "$SERVER_PID" ] && kill "$SERVER_PID" 2>/dev/null
    wait 2>/dev/null
    rm -rf "$WORK_DIR"
}
trap cleanup EXIT

python3 "$CUR_DIR"/helpers/fake_hdfs_namenode.py --port-file "$WORK_DIR/ports" --log "$WORK_DIR/log" &
SERVER_PID=$!
for _ in $(seq 1 300); do
    [ -s "$WORK_DIR/ports" ] && break
    sleep 0.1
done
NAMENODE_PORT=$(head -n 1 "$WORK_DIR/ports")

# Prints the calls that the namenode and the datanode have received since the last call, without repetitions.
show_log()
{
    sort -u "$WORK_DIR/log"
    : > "$WORK_DIR/log"
}

# Runs a query that reads the file $1 and prints its result or the code of its error.
read_file()
{
    local query_id="${CLICKHOUSE_DATABASE}_$1"
    echo "-- $1"
    $CLICKHOUSE_CLIENT --query_id "$query_id" -q "SELECT * FROM hdfs('hdfs://127.0.0.1:${NAMENODE_PORT}/$1.tsv', 'TSV', 's String')" 2>&1 \
        | grep -o -m1 -e '^hello$' -e 'NETWORK_ERROR' -e 'INCORRECT_DATA' -e 'Too large response' -e 'Malformed varint' -e 'Unsupported protobuf wire type 3' -e 'Cannot read all data'
    show_log
}

read_file ok
read_file frame_size_lies
read_file frame_too_large
read_file varint_too_long
read_file group_wire_type

# The frame of 100 MiB that was declared, but not sent, was not allocated: a query that reads the file uses about 4 MiB.
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
    SELECT count(), max(memory_usage) < 32 * 1024 * 1024
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'ExceptionWhileProcessing'
        AND query_id = currentDatabase() || '_frame_size_lies'"

# The server is alive.
$CLICKHOUSE_CLIENT -q "SELECT 1"
