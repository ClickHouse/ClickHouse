#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Depends on S3
# Tag no-replicated-database: the data can be inserted on a different node

# A materialized view detached during a consumption cycle must stop the cycle: the files the cycle has not read yet
# stay unprocessed and reach the view once it is attached back, instead of being committed with their rows discarded.

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

S3_PATH="test/${CLICKHOUSE_DATABASE}_06135"
FILES=30

# One row per file.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/${S3_PATH}/data_{_partition_id}.csv', format = CSV, structure = 'x UInt64', partition_strategy = 'wildcard')
    PARTITION BY x SELECT number + 1 AS x FROM numbers(${FILES})
"

# One file per batch, and the view sleeps 0.1 s per row, so the cycle takes at least 3 seconds.
# The polling timeouts are one hour, so only `SYSTEM REFRESH` starts a cycle.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE queue (x UInt64)
    ENGINE = S3Queue('http://localhost:11111/${S3_PATH}/*.csv', 'CSV')
    SETTINGS
        keeper_path = '/clickhouse/${CLICKHOUSE_DATABASE}/06135_s3queue',
        mode = 'unordered',
        after_processing = 'keep',
        processing_threads_num = 1,
        max_processed_files_before_commit = 1,
        polling_min_timeout_ms = 3600000,
        polling_max_timeout_ms = 3600000;
    CREATE MATERIALIZED VIEW mv TO dst AS SELECT x FROM queue WHERE sleepEachRow(0.1) = 0;
    SYSTEM REFRESH queue;
"

for _ in $(seq 1 600); do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM dst")" -ge 1 ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "DETACH TABLE mv"
# Keep the view detached while the cycle goes on to its next batch.
sleep 1
$CLICKHOUSE_CLIENT -q "ATTACH TABLE mv; SYSTEM REFRESH queue;"

for _ in $(seq 1 600); do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM dst")" -ge $FILES ] && break
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "
    SELECT count(), sum(x) FROM dst;
    DROP TABLE mv SYNC;
    DROP TABLE queue SYNC;
"
