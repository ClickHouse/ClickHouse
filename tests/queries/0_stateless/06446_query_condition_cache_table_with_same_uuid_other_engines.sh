#!/usr/bin/env bash
# Tags: no-fasttest, no-ordinary-database, no-replicated-database
# Tag no-fasttest: needs Parquet
# Tag no-ordinary-database: the table needs a UUID
# Tag no-replicated-database: an explicit UUID is not allowed in a Replicated database

# A table created again with the same UUID names its parts like the previous table with this UUID did,
# and must not reuse the cached data of those parts.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Other engines read through the mmap cache too when the reader executor passes the file size.
function create_log()
{
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS tab_log SYNC;
        CREATE TABLE tab_log UUID '$2' (a UInt64 CODEC(NONE)) ENGINE = $1;"
}

function query_log()
{
    $CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_DATABASE}_log_$1" -q "SELECT count() FROM tab_log WHERE a < 50
        SETTINGS use_reader_executor = 1, local_filesystem_read_method = 'mmap', min_bytes_to_use_mmap_io = 1"
}

uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
create_log Log "$uuid"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab_log SELECT number + 100 FROM numbers(100)"
query_log 1
create_log Log "$uuid"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab_log SELECT number FROM numbers(100)"
query_log 2
# Both reads went through the mmap cache: the legacy read path, which the executor can fall back to, does not map these files.
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "SELECT countIf(ProfileEvents['MMappedFileCacheHits'] + ProfileEvents['MMappedFileCacheMisses'] > 0)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
        AND query_id IN ('${CLICKHOUSE_DATABASE}_log_1', '${CLICKHOUSE_DATABASE}_log_2')"
# A table of any engine moved to a database without UUIDs gives its UUID up too.
create_log Log "$uuid"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab_log SELECT number + 100 FROM numbers(100)"
query_log 3
$CLICKHOUSE_CLIENT --allow_deprecated_database_ordinary=1 --send_logs_level=error -q "
    DROP DATABASE IF EXISTS ${CLICKHOUSE_DATABASE}_ordinary SYNC;
    CREATE DATABASE ${CLICKHOUSE_DATABASE}_ordinary ENGINE = Ordinary;
    RENAME TABLE tab_log TO ${CLICKHOUSE_DATABASE}_ordinary.tab_log;"
create_log Log "$uuid"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab_log SELECT number FROM numbers(100)"
query_log 4
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${CLICKHOUSE_DATABASE}_ordinary SYNC"
$CLICKHOUSE_CLIENT -q "DROP TABLE tab_log SYNC"

# Other engines write query condition cache entries under the UUID too: a File table over the same file,
# created again with other reader settings.
FILE="${CLICKHOUSE_DATABASE}_05480.parquet"
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION file('$FILE', Parquet, 'K UInt64, x UInt8') SELECT 1, 1 FROM numbers(100)
    SETTINGS output_format_parquet_row_group_size = 10, engine_file_truncate_on_insert = 1"
# Backdate the file so its version token has settled and the cache engages.
touch -d '2020-01-01 00:00:00' "${USER_FILES_PATH:?}/$FILE"

function create_file()
{
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS tab_file SYNC;
        CREATE TABLE tab_file UUID '$1' (k UInt64, x UInt8) ENGINE = File(Parquet, '$FILE')
            SETTINGS input_format_parquet_case_insensitive_column_matching = $2;"
}

function query_file()
{
    $CLICKHOUSE_CLIENT -q "SELECT sum(x) FROM tab_file WHERE k = 1
        SETTINGS use_query_condition_cache = 1, optimize_move_to_prewhere = 1"
}

uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
# Without case-insensitive matching the file has no column k, which is read as 0.
create_file "$uuid" 0
query_file
create_file "$uuid" 1
query_file
$CLICKHOUSE_CLIENT -q "DROP TABLE tab_file SYNC"
rm -f "${USER_FILES_PATH:?}/$FILE"
