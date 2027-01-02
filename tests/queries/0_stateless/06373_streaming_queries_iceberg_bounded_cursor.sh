#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-replicated-database: `ALTER TABLE ... EXECUTE` runs as replicated DDL there and returns no result rows
#
# `STREAM BOUNDED UNORDERED CURSOR` on an Iceberg table reads the rows appended after the snapshot of the cursor,
# up to the snapshot of the query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="${CLICKHOUSE_USER_FILES_UNIQUE}"
trap 'rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}" 2>/dev/null' EXIT

CLIENT="${CLICKHOUSE_CLIENT} --enable_streaming_queries=1 --allow_insert_into_iceberg=1"

# The snapshot that is the parent of no other one.
current_snapshot()
{
    ${CLIENT} --query "
        SELECT snapshot_id FROM system.iceberg_history
        WHERE database = currentDatabase() AND table = '$1'
            AND snapshot_id NOT IN (SELECT parent_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = '$1')"
}

${CLIENT} --query "CREATE TABLE t (id Int64) ENGINE = IcebergLocal('${TABLE_PATH}/t/', 'Parquet')"

echo '--- empty table'
${CLIENT} --query "SELECT id FROM t STREAM BOUNDED UNORDERED ORDER BY id"
${CLIENT} --query "SELECT id FROM t STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': 1}" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'

${CLIENT} --query "INSERT INTO t VALUES (1), (2)"
s1=$(current_snapshot t)
${CLIENT} --query "INSERT INTO t VALUES (3)"
s2=$(current_snapshot t)
${CLIENT} --query "INSERT INTO t VALUES (4)"
s3=$(current_snapshot t)

echo '--- without a cursor'
${CLIENT} --query "SELECT id FROM t STREAM BOUNDED UNORDERED ORDER BY id"

echo '--- from the first snapshot'
${CLIENT} --query "SELECT id FROM t STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': ${s1}} ORDER BY id"
${CLIENT} --query "SELECT count() FROM t STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': ${s1}}"
${CLIENT} --query "SELECT id FROM t STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': ${s1}} WHERE id > 3 ORDER BY id"

echo '--- from the second snapshot'
${CLIENT} --query "SELECT id FROM t STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': ${s2}} ORDER BY id"

echo '--- from the current snapshot'
${CLIENT} --query "SELECT id FROM t STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': ${s3}} ORDER BY id"

echo '--- up to the second snapshot'
${CLIENT} --iceberg_snapshot_id="${s2}" --query "SELECT id FROM t STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': ${s1}} ORDER BY id"

echo '--- a cursor after the snapshot of the query'
${CLIENT} --iceberg_snapshot_id="${s2}" --query "SELECT id FROM t STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': ${s3}}" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'

echo '--- bad cursors'
${CLIENT} --query "SELECT id FROM t STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': 1}" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
${CLIENT} --query "SELECT id FROM t STREAM BOUNDED UNORDERED CURSOR {'x': 1}" 2>&1 | grep -o -m1 'INVALID_CURSOR_LOOKUP'

echo '--- unsupported streams'
${CLIENT} --query "SELECT id FROM t STREAM" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
${CLIENT} --query "SELECT id FROM t STREAM BOUNDED" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
${CLIENT} --query "SELECT id FROM t STREAM UNORDERED" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
${CLIENT} --query "SELECT id FROM t STREAM BOUNDED UNORDERED TAIL" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'

echo '--- deleted rows are not followed'
${CLIENT} --mutations_sync=2 --query "ALTER TABLE t DELETE WHERE id = 3"
${CLIENT} --query "SELECT id FROM t ORDER BY id"
${CLIENT} --query "SELECT id FROM t STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': ${s1}} ORDER BY id"

echo '--- appended after the delete'
${CLIENT} --query "INSERT INTO t VALUES (5)"
${CLIENT} --query "SELECT id FROM t STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': ${s3}} ORDER BY id"

echo '--- expired cursor'
${CLIENT} --query "CREATE TABLE t_expired (id Int64) ENGINE = IcebergLocal('${TABLE_PATH}/t_expired/', 'Parquet')"
${CLIENT} --query "INSERT INTO t_expired VALUES (1)"
e1=$(current_snapshot t_expired)
${CLIENT} --query "INSERT INTO t_expired VALUES (2)"
${CLIENT} --query "SELECT id FROM t_expired STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': ${e1}} ORDER BY id"
${CLIENT} --allow_expire_snapshots=1 --query "ALTER TABLE t_expired EXECUTE expire_snapshots(retention_period = '1ms', retain_last = 1)" > /dev/null
${CLIENT} --query "SELECT id FROM t_expired STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': ${e1}}" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'

echo '--- TopN after a read of the whole table filled the query condition cache'
TOP_N="--use_query_condition_cache=1 --use_query_condition_cache_for_top_k=1 --use_top_k_dynamic_filtering=1 --query_plan_max_limit_for_top_k_optimization=1000 --use_iceberg_top_k_file_pruning=0 --max_threads=1"
${CLIENT} --query "CREATE TABLE t_top_n (k Int64) ENGINE = IcebergLocal('${TABLE_PATH}/t_top_n/', 'Parquet')"
${CLIENT} --query "INSERT INTO t_top_n VALUES (0)"
n1=$(current_snapshot t_top_n)
${CLIENT} --query "INSERT INTO t_top_n SELECT number + 1000 FROM numbers(128)"
${CLIENT} ${TOP_N} --query "SELECT k FROM t_top_n ORDER BY k LIMIT 1"
${CLIENT} ${TOP_N} --query "SELECT k FROM t_top_n STREAM BOUNDED UNORDERED CURSOR {'snapshot_id': ${n1}} ORDER BY k LIMIT 1"

${CLIENT} --query "DROP TABLE t"
${CLIENT} --query "DROP TABLE t_top_n"
${CLIENT} --query "DROP TABLE t_expired"
