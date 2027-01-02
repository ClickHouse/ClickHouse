#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-random-detach
# Tag no-fasttest: Depends on S3
# Tag no-replicated-database: the data can be inserted on a different node
# Tag no-random-detach: `system.s3queue_metadata_cache` shows the file statuses that the `queue` table keeps in
#   memory, and a table reattached after the wait loop starts with an empty cache, so the final `SELECT` returns no
#   rows

# The `Values` format can interpret SQL expressions found in the data. `S3Queue` consumes the files in the
# background with a context that has no user, so an expression in a file would run with unrestricted access
# on behalf of whoever wrote the file, e.g. a subquery would read any table. Only literals are accepted there,
# and the format settings of the table cannot change it: a file with an expression fails to be processed.

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

S3_PATH="test/${CLICKHOUSE_DATABASE}_values_s3queue"
KEEPER_PATH="/clickhouse/${CLICKHOUSE_DATABASE}/values_s3queue"

function upload()
{
    $CLICKHOUSE_CLIENT --param_data "$2" -q "
        INSERT INTO FUNCTION s3(s3_conn, url = 'http://localhost:11111/${S3_PATH}/$1', format = RawBLOB, structure = 'data String')
        SELECT {data:String} SETTINGS s3_truncate_on_insert = 1
    "
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE secret (s String) ENGINE = Memory;
    INSERT INTO secret VALUES ('top secret');
"

# The value `1e1` is a literal which the streaming parser of `UInt64` does not take,
# so it goes through the SQL parser as the expressions do.
upload literals.values "(1, 'a literal'), (1e1, 'a literal for the SQL parser')"
upload subquery.values "(2, (SELECT s FROM ${CLICKHOUSE_DATABASE}.secret))"
upload function.values "(3, concat('a ', 'function'))"

$CLICKHOUSE_CLIENT --send_logs_level=error -q "
    CREATE TABLE dst (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
    CREATE TABLE queue (k UInt64, v String)
    ENGINE = S3Queue('http://localhost:11111/${S3_PATH}/*.values', 'Values')
    SETTINGS
        keeper_path = '${KEEPER_PATH}',
        mode = 'unordered',
        after_processing = 'keep',
        loading_retries = 0,
        input_format_values_interpret_expressions = 1,
        input_format_values_deduce_templates_of_expressions = 1;
    CREATE MATERIALIZED VIEW mv TO dst AS SELECT k, v FROM queue;
"

# Every file gets its final state: processed or failed.
for _ in $(seq 1 600); do
    [ "$($CLICKHOUSE_CLIENT -q "
        SELECT count() FROM system.s3queue_metadata_cache
        WHERE zookeeper_path LIKE '%${KEEPER_PATH}%' AND status IN ('Processed', 'Failed')")" -eq 3 ] && break
    sleep 0.5
done

$CLICKHOUSE_CLIENT -q "
    SELECT * FROM dst ORDER BY k;

    SELECT file_name, status, extract(exception, 'Only literals are accepted')
    FROM system.s3queue_metadata_cache
    WHERE zookeeper_path LIKE '%${KEEPER_PATH}%'
    ORDER BY file_name;

    DROP TABLE mv SYNC;
    DROP TABLE queue SYNC;
"
