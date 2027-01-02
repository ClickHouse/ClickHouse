#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Depends on S3
# Tag no-replicated-database: The replicas share the metadata in keeper, it is removed only with the last of them

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# DROP TABLE removes the metadata from keeper while a direct SELECT still holds a file.
# The table is re-created with the same keeper path, so the file is then held by the new table:
# by its direct SELECT (`select`) or by its materialized view (`view`).
# In `view_commit` the first SELECT also commits the file when it ends.
# Prints nothing and returns 1 if DROP did not come during the first SELECT.
function try_case()
{
    local consumer=$1
    local mode=$2
    local extra_settings=$3
    local attempt=$4

    local case_name="${consumer}_${mode}"
    local name="${case_name}_${attempt}"
    local s3_path="test/${CLICKHOUSE_DATABASE}_06501_${name}"
    local keeper_path="/clickhouse/${CLICKHOUSE_DATABASE}/06501_${name}"
    local query_id="${CLICKHOUSE_DATABASE}_06501_${name}"
    local select_errors="${CLICKHOUSE_TMP}/${query_id}.err"

    local create="
        CREATE TABLE queue_${name} (x UInt64)
        ENGINE = S3Queue('http://localhost:11111/${s3_path}/*.csv', 'CSV')
        SETTINGS keeper_path = '${keeper_path}', mode = '${mode}', polling_min_timeout_ms = 100${extra_settings}"

    local create_first="$create"
    if [ "$consumer" = view_commit ]; then
        create_first="${create}, commit_on_select = 1"
    fi

    # The file is read as one block, so it is held for the 2.5 seconds of the sleep
    local filter="WHERE NOT ignore(sleepEachRow(0.1))"
    local select="
        SELECT '${case_name}', count(), sum(x) FROM queue_${name} ${filter}
        SETTINGS stream_like_engine_allow_direct_select = 1, max_threads = 1, max_block_size = 65409"
    local second_consumer="$select"
    if [ "$consumer" != select ]; then
        second_consumer="CREATE MATERIALIZED VIEW mv_${name} TO dst_${name} AS SELECT x FROM queue_${name} ${filter}"
    fi

    $CLICKHOUSE_CLIENT -q "
        INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/${s3_path}/data.csv', format = CSV)
        SELECT number FROM numbers(25) SETTINGS s3_truncate_on_insert = 1;
        CREATE TABLE dst_${name} (x UInt64) ENGINE = MergeTree ORDER BY x;
        ${create_first}"

    # Fails with QUERY_WAS_CANCELLED, because the table is dropped
    $CLICKHOUSE_CLIENT --query_id "$query_id" -q "$select" >/dev/null 2>"$select_errors" &
    local select_pid=$!

    local result=""
    until [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$query_id' AND read_rows > 0")" = 1 ]; do
        if ! kill -0 $select_pid 2>/dev/null; then
            select_pid=""
            break
        fi
        sleep 0.1
    done

    if [ -n "$select_pid" ]; then
        # One client call, and DROP does not wait for the first SELECT, so that both consumers hold the file at the same time
        result=$($CLICKHOUSE_CLIENT --database_atomic_wait_for_drop_and_detach_synchronously=0 -q "
            DROP TABLE queue_${name};
            ${create};
            ${second_consumer}")

        wait $select_pid
    fi

    local overlap=0
    grep -q 'Table is being dropped' "$select_errors" && overlap=1
    rm -f "$select_errors"

    if [ "$overlap" = 1 ] && [ "$consumer" != select ]; then
        result="${case_name} not processed"
        for _ in $(seq 1 600); do
            if [ "$($CLICKHOUSE_CLIENT -q "SELECT status FROM system.s3queue_metadata_cache WHERE zookeeper_path LIKE '%${keeper_path}'")" = Processed ]; then
                result=$($CLICKHOUSE_CLIENT -q "SELECT '${case_name}', count(), sum(x) FROM dst_${name}")
                break
            fi
            sleep 0.1
        done
    fi

    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS mv_${name};
        DROP TABLE queue_${name};
        DROP TABLE dst_${name}"

    [ "$overlap" = 1 ] || return 1
    echo "$result"
}

function run_case()
{
    # On a slow machine the first SELECT can end before DROP
    local attempt
    for attempt in {1..5}; do
        try_case "$1" "$2" "${3:-}" "$attempt" && return
    done
    echo "$1_$2 no overlap"
}

{
    run_case select unordered &
    run_case select ordered ", buckets = 2" &
    run_case view unordered &
    run_case view ordered ", buckets = 2" &
    run_case view_commit unordered &
    run_case view_commit ordered ", buckets = 2" &
    wait
} | sort
