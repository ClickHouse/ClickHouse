#!/usr/bin/env bash
# Tags: no-fasttest, zookeeper, no-replicated-database
# Tag no-fasttest: the `S3Queue` engine is not built in the fast test.
# Tag zookeeper: the queue metadata lives in keeper.
# Tag no-replicated-database: the queue table would be created on several replicas, which would all consume the same files.

# `loading_retries = N` gives a file that keeps failing one initial attempt plus N retries.
# The `exclusive` mode used to give one attempt fewer than the `unordered` and `ordered` modes,
# so with `loading_retries = 1` a single failure was already final.
# https://github.com/ClickHouse/ClickHouse/issues/119378

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function upload()
{
    $CLICKHOUSE_CLIENT --param_data "$3" -q "
        INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/$1/$2', format = RawBLOB, structure = 'data String')
        SELECT {data:String} SETTINGS s3_truncate_on_insert = 1
    "
}

function failed_attempts()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM FLUSH LOGS s3queue_log;
        SELECT count() FROM system.s3queue_log
        WHERE database = currentDatabase() AND table = '$1' AND file_name LIKE '%/bad.csv' AND status = 'Failed'
    "
}

function wait_processed()
{
    for _ in $(seq 1 600); do
        [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM dst_$1 WHERE a = $2")" -eq 1 ] && return
        sleep 0.2
    done
    echo "File $2.csv was not processed in mode $1"
}

for mode in exclusive unordered; do
    for retries in 1 2; do
        name="${mode}_${retries}"
        s3_path="test/${CLICKHOUSE_DATABASE}_${name}"

        # Cannot be parsed as `UInt32`, so every attempt fails.
        upload "$s3_path" bad.csv "failed,1,1"

        $CLICKHOUSE_CLIENT -q "
            CREATE TABLE dst_${name} (a UInt32, b UInt32, c UInt32) ENGINE = MergeTree ORDER BY a;
            CREATE TABLE queue_${name} (a UInt32, b UInt32, c UInt32)
            ENGINE = S3Queue(s3_conn, filename = '${CLICKHOUSE_DATABASE}_${name}/*.csv', format = CSV)
            SETTINGS
                keeper_path = '/clickhouse/${CLICKHOUSE_DATABASE}/${name}',
                mode = '${mode}',
                after_processing = 'keep',
                loading_retries = ${retries},
                processing_threads_num = 1,
                polling_min_timeout_ms = 100,
                polling_max_timeout_ms = 100,
                polling_backoff_ms = 0,
                enable_logging_to_s3queue_log = 1;
            CREATE MATERIALIZED VIEW mv_${name} TO dst_${name} AS SELECT * FROM queue_${name};
        "

        expected=$((retries + 1))
        for _ in $(seq 1 600); do
            [ "$(failed_attempts "queue_${name}")" -ge "$expected" ] && break
            sleep 0.2
        done

        # The files below are listed after the last attempt for `bad.csv`, so once they are processed,
        # `bad.csv` has had the chance to be taken once more if it were not given up.
        upload "$s3_path" 1.csv "1,1,1"
        wait_processed "$name" 1
        upload "$s3_path" 2.csv "2,2,2"
        wait_processed "$name" 2

        echo "mode = ${mode}, loading_retries = ${retries}: $(failed_attempts "queue_${name}") failed attempts"

        $CLICKHOUSE_CLIENT -q "
            DROP TABLE mv_${name} SYNC;
            DROP TABLE queue_${name} SYNC;
            DROP TABLE dst_${name} SYNC;
        "
    done
done
