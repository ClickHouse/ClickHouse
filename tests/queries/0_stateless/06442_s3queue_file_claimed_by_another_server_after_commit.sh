#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-parallel
# Tag no-fasttest: Depends on S3
# Tag no-replicated-database: the data can be inserted on a different node
# Tag no-parallel: the failpoint is global for the server and pauses only once

# After the commit another server can claim the file again, so a new `processing` node can appear at any moment.
# The check of this node, which exists in debug and sanitizer builds only, must not take that claim for ours.

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FAILPOINT="object_storage_queue_pause_after_commit"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"
}
trap cleanup EXIT

# check <the node that the commit creates: processed or failed> <the value in the file>
function check()
{
    local state=$1
    local value=$2
    local s3_path="test/${CLICKHOUSE_DATABASE}_s3queue_claimed_${state}"
    local keeper_path="/clickhouse/${CLICKHOUSE_DATABASE}/s3queue_claimed_${state}"

    echo "-- $state"

    $CLICKHOUSE_CLIENT -q "
        INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/${s3_path}/data.csv', format = CSV)
        SELECT ${value} SETTINGS s3_truncate_on_insert = 1;
        SYSTEM ENABLE FAILPOINT $FAILPOINT;
    "

    # A paused table runs only the cycle of `SYSTEM REFRESH`, so nothing changes the status of the file afterwards.
    $CLICKHOUSE_CLIENT --send_logs_level=error -q "
        CREATE TABLE dst_${state} (x UInt64) ENGINE = MergeTree ORDER BY x;
        CREATE TABLE queue_${state} (x UInt64)
        ENGINE = S3Queue('http://localhost:11111/${s3_path}/*.csv', 'CSV')
        SETTINGS
            keeper_path = '${keeper_path}',
            mode = 'unordered',
            after_processing = 'keep',
            loading_retries = 2,
            processing_threads_num = 1,
            polling_min_timeout_ms = 3600000,
            polling_max_timeout_ms = 3600000;
        SYSTEM PAUSE queue_${state};
        CREATE MATERIALIZED VIEW mv_${state} TO dst_${state} AS SELECT x FROM queue_${state};
        SYSTEM REFRESH queue_${state};
        SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE;
    "

    # The commit is done: our claim is replaced with the resulting node.
    $CLICKHOUSE_CLIENT -q "
        SELECT '$state', count() FROM system.zookeeper WHERE path = '${keeper_path}/${state}';
        SELECT 'processing', count() FROM system.zookeeper WHERE path = '${keeper_path}/processing';
    "

    # The name is `<hash>`, or `<hash>.retriable` for a failure that will be retried.
    local node
    node=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.zookeeper WHERE path = '${keeper_path}/${state}'")
    local processing_node="${keeper_path}/processing/${node%.retriable}"

    # The cleanup thread of any server can remove the resulting node, and then another server claims the file.
    $CLICKHOUSE_KEEPER_CLIENT -q "
        rm '${keeper_path}/${state}/${node}';
        create '${processing_node}' 'another_server';
    "

    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"

    # The status changes after the check, so the final status means that the check has passed.
    local status="Processing"
    for _ in $(seq 1 600); do
        status=$($CLICKHOUSE_CLIENT -q "
            SELECT status FROM system.s3queue_metadata_cache WHERE zookeeper_path LIKE '%${keeper_path}'")
        [ "$status" != "Processing" ] && break
        sleep 0.1
    done
    echo "$status"

    $CLICKHOUSE_CLIENT -q "
        SELECT value FROM system.zookeeper WHERE path = '${keeper_path}/processing';
        DROP TABLE mv_${state} SYNC;
        DROP TABLE queue_${state} SYNC;
        DROP TABLE dst_${state} SYNC;
    "
}

check processed 1
# `UInt64` cannot parse a negative number.
check failed -1
