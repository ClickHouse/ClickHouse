#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-simple-replicated-merge-tree
# Tag no-simple-replicated-merge-tree: streaming queries are not supported

# A streaming read started before its first snapshot still resumes from its cursor. `SYSTEM STOP PULLING REPLICATION LOG`
# holds back the first snapshot of `r2`, and the read limit makes the source wake up while it waits.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

# A Keeper fault after a block number is allocated would make the block numbers, and so the cursor, nondeterministic.
STREAMING_CLIENT="$STREAMING_CLIENT --insert_keeper_fault_injection_probability=0 --max_rows_to_read=1000000000"
CURSOR="{'0': {'block_number': 1, 'block_offset': 0}, '1': {'block_number': 1, 'block_offset': 0}}"

# Waits until the stream query has run for 3 s, twice the longest re-dispatch interval of the read limit.
wait_running()
{
    for _ in $(seq 1 600); do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$1' AND elapsed >= 3")" = "1" ] && return
        sleep 0.1
    done
    echo "Query $1 did not run for 3 s"
}

$STREAMING_CLIENT -q "
    CREATE TABLE r1 (p UInt8, a UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/r', 'r1') ORDER BY a PARTITION BY p SETTINGS $STREAMING_TABLE_SETTINGS;
    CREATE TABLE r2 (p UInt8, a UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/r', 'r2') ORDER BY a PARTITION BY p SETTINGS $STREAMING_TABLE_SETTINGS;
    INSERT INTO r1 VALUES (0, 1), (0, 2), (1, 10);
    INSERT INTO r1 VALUES (0, 3), (1, 20);
    SYSTEM SYNC REPLICA r2;
    SYSTEM STOP PULLING REPLICATION LOG r2;
"

echo "--- unbounded"
qid="${CLICKHOUSE_DATABASE}_unbounded"
read -r fifo pid < <(spawn $STREAMING_CLIENT --query_id "$qid" -q "SELECT a FROM r2 STREAM CURSOR $CURSOR")
wait_running "$qid"
$STREAMING_CLIENT -q "SYSTEM START PULLING REPLICATION LOG r2"
$STREAMING_CLIENT -q "INSERT INTO r1 VALUES (0, 4)"
read_until "$fifo" "4"
$STREAMING_CLIENT -q "INSERT INTO r1 VALUES (1, 30)"
read_until "$fifo" "30"
cleanup "$fifo" "$pid" > /dev/null

echo "--- bounded"
$STREAMING_CLIENT -q "SYSTEM SYNC REPLICA r2; SYSTEM STOP PULLING REPLICATION LOG r2"
out="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_bounded"
qid="${CLICKHOUSE_DATABASE}_bounded"
$STREAMING_CLIENT --query_id "$qid" -q "SELECT a FROM r2 STREAM BOUNDED CURSOR $CURSOR ORDER BY ALL" > "$out" 2>&1 &
pid=$!
wait_running "$qid"
$STREAMING_CLIENT -q "SYSTEM START PULLING REPLICATION LOG r2"
wait "$pid"
cat "$out"
rm -f "$out"

$STREAMING_CLIENT -q "DROP TABLE r1 SYNC; DROP TABLE r2 SYNC"
