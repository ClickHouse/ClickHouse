#!/usr/bin/env bash
# Tags: no-fasttest, zookeeper, no-replicated-database, no-ordinary-database
# no-replicated-database: this test explicitly creates a Replicated database.

# Two checks of the definition of an incremental refresh:
# - `group_by_overflow_mode = 'any'` stops adding new keys after `max_rows_to_group_by`, so the refresh would succeed
#   with a partial result and the cursor would move past the omitted keys. It is rejected like the mode `break`.
# - A source in a database with `lazy_load_tables` is a `TableProxy` until something reads it. The check that
#   a coordinated refresh does not read a source with a cursor local to a server (`FileLog`) must look through it.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

echo '--- group_by_overflow_mode = any'
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE src (k UInt64) ENGINE = MergeTree ORDER BY k
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE TABLE tgt (k UInt64) ENGINE = MergeTree ORDER BY k;
"
${CLICKHOUSE_CLIENT} --query "
    CREATE MATERIALIZED VIEW mv REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
        AS SELECT k FROM src GROUP BY k
        SETTINGS max_rows_to_group_by = 1, group_by_overflow_mode = 'any'" 2>&1 | grep -o -F -m1 "'any' is not supported in the query of an incremental refresh"
${CLICKHOUSE_CLIENT} --query "
    CREATE MATERIALIZED VIEW mv REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
        AS SELECT k FROM src GROUP BY k
        SETTINGS max_rows_to_group_by = 1, group_by_overflow_mode = 'break'" 2>&1 | grep -o -F -m1 "'break' is not supported in the query of an incremental refresh"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'mv'"

echo '--- a FileLog source that is not loaded yet'
dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "$dir"
mkdir -p "$dir"
printf '1\n2\n' > "$dir/a.log"

lazy_db="${CLICKHOUSE_DATABASE}_lazy"
replicated_db="${CLICKHOUSE_DATABASE}_r"
client="${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none"

# The check runs both when the view is created and before each refresh (the same function). A source of an
# incremental refresh cannot be dropped or replaced, so check it at the creation of the view, with a source
# that is still a `TableProxy`.
$client --query "
    DROP DATABASE IF EXISTS ${lazy_db};
    CREATE DATABASE ${lazy_db} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE ${lazy_db}.src (k UInt64) ENGINE = FileLog('$dir', 'CSV');
    DETACH DATABASE ${lazy_db};
    ATTACH DATABASE ${lazy_db};
    SELECT engine FROM system.tables WHERE database = '${lazy_db}' AND name = 'src';

    CREATE DATABASE ${replicated_db} ENGINE = Replicated('/test/{database}/incremental_refresh_lazy_file_log', 'shard1', 'replica1');
    CREATE TABLE ${replicated_db}.tgt (k UInt64) ENGINE = MergeTree ORDER BY k;
"
$client --query "
    CREATE MATERIALIZED VIEW ${replicated_db}.mv REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO ${replicated_db}.tgt EMPTY
        AS SELECT k FROM ${lazy_db}.src" 2>&1 | grep -o -F -m1 "whose streaming cursor is local to a server"
$client --query "SELECT count() FROM system.tables WHERE database = '${replicated_db}' AND name = 'mv'"

$client --query "
    DROP DATABASE ${replicated_db} SYNC;
    DROP DATABASE ${lazy_db} SYNC;
"
${CLICKHOUSE_CLIENT} --query "DROP TABLE tgt; DROP TABLE src"
rm -rf "$dir"
