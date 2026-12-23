#!/usr/bin/env bash
# Tags: no-fasttest, zookeeper, no-replicated-database
# Tag no-fasttest: Depends on S3
# Tag no-replicated-database: the data can be inserted on a different node

# In `ordered` mode a file whose insert failed must be retried before a newer file is committed.
# Otherwise the newer file moves the processed pointer past the failed file, and it is never read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `send_logs_level`: the failed inserts are reported in the server log.
# `ast_fuzzer_any_query`: a replayed `CREATE` would be a second queue on the same `keeper_path`.
CLIENT="$CLICKHOUSE_CLIENT --send_logs_level=fatal --ast_fuzzer_any_query 0"
S3_PATH="test/${CLICKHOUSE_DATABASE}_06373"
KEEPER="/clickhouse/${CLICKHOUSE_DATABASE}/06373"
FILES=4
REGEX='^(?P<host>[a-z]+)_[0-9]+[.]csv$'

# $1 case, $2 extra settings of the queue
run_case()
{
    # The first file has the value which the constraint of `dst_$1` rejects.
    for i in $(seq 1 $FILES); do
        $CLIENT -q "
            INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/${S3_PATH}/$1/host_${i}.csv', format = CSV)
            SELECT if(${i} = 1, 1000, ${i}) SETTINGS s3_truncate_on_insert = 1"
    done

    # One file per batch, so the newer files are listed, but not read, when the first insert fails.
    $CLIENT -q "
        CREATE TABLE dst_$1 (x UInt64, CONSTRAINT no_thousand CHECK x != 1000) ENGINE = MergeTree ORDER BY x;
        CREATE TABLE queue_$1 (x UInt64)
        ENGINE = S3Queue('http://localhost:11111/${S3_PATH}/$1/*.csv', 'CSV')
        SETTINGS
            keeper_path = '${KEEPER}/$1',
            mode = 'ordered',
            after_processing = 'keep',
            loading_retries = 100000,
            max_processed_files_before_commit = 1,
            polling_min_timeout_ms = 100,
            polling_max_timeout_ms = 100,
            polling_backoff_ms = 0,
            $2;
        CREATE MATERIALIZED VIEW mv_$1 TO dst_$1 AS SELECT x FROM queue_$1;"

    # Two failed inserts: the first file failed and was tried again.
    FAILED_TWICE="SELECT sum(value) >= 2 FROM system.dimensional_metrics
        WHERE metric = 'object_storage_queue_failures_total' AND labels['stage'] = 'insert'
            AND labels['database'] = currentDatabase() AND labels['table'] = 'queue_$1'"
    for _ in $(seq 1 600); do
        [ "$($CLIENT -q "$FAILED_TWICE")" -eq 1 ] && break
        sleep 0.1
    done

    $CLIENT -q "
        SELECT '$1', 'the first file was tried twice', ($FAILED_TWICE);
        SELECT '$1', 'rows before the constraint is dropped', count() FROM dst_$1;
        ALTER TABLE dst_$1 DROP CONSTRAINT no_thousand;"

    for _ in $(seq 1 600); do
        [ "$($CLIENT -q "SELECT count() >= ${FILES} FROM dst_$1")" -eq 1 ] && break
        sleep 0.1
    done

    $CLIENT -q "
        SELECT '$1', count(), sum(x) FROM dst_$1;
        DROP TABLE mv_$1 SYNC;
        DROP TABLE queue_$1 SYNC;
        DROP TABLE dst_$1 SYNC;"
}

run_case plain "processing_threads_num = 1"

# All files have the same partition key, so they share one bucket and one processed pointer.
run_case buckets "processing_threads_num = 2, buckets = 2, bucketing_mode = 'partition',
    partitioning_mode = 'regex', partition_regex = '${REGEX}', partition_component = 'host'"
