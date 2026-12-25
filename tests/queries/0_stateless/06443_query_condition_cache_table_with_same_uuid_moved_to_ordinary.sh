#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database
# Tag no-ordinary-database: the table needs a UUID
# Tag no-replicated-database: an explicit UUID is not allowed in a Replicated database

# A table created again with the same UUID names its parts like the previous table with this UUID did,
# and must not reuse the cached data of those parts.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function create()
{
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS tab SYNC;
        CREATE TABLE tab UUID '$1' (a UInt64) ENGINE = MergeTree ORDER BY tuple()
            SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';"
}

# use_statistics_for_part_pruning = 0: the statistics would skip the part with no match before the cache records it.
function query()
{
    for prewhere in 0 1; do
        $CLICKHOUSE_CLIENT -q "SELECT count() FROM $1 WHERE a < 50
            SETTINGS use_query_condition_cache = 1, use_statistics_for_part_pruning = 0, use_uncompressed_cache = 1,
                use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1,
                optimize_move_to_prewhere = $prewhere"
    done
}

# A table moved to a database without UUIDs keeps its parts, and its UUID can be used again.
uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
create "$uuid"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab SELECT number + 100 FROM numbers(100)"
query tab
# send_logs_level: the server warns once about the first Ordinary database.
$CLICKHOUSE_CLIENT --allow_deprecated_database_ordinary=1 --send_logs_level=error -q "
    DROP DATABASE IF EXISTS ${CLICKHOUSE_DATABASE}_ordinary SYNC;
    CREATE DATABASE ${CLICKHOUSE_DATABASE}_ordinary ENGINE = Ordinary;
    RENAME TABLE tab TO ${CLICKHOUSE_DATABASE}_ordinary.tab;"
create "$uuid"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab SELECT number FROM numbers(100)"
query tab
# The marks are found by the part path too, and data that compresses differently has other marks.
create "$uuid"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab SELECT intHash64(number) FROM numbers(100000)"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(a) FROM tab"
$CLICKHOUSE_CLIENT -q "RENAME TABLE tab TO ${CLICKHOUSE_DATABASE}_ordinary.tab2"
create "$uuid"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab SELECT number FROM numbers(100000)"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(a) FROM tab"
# The primary index of a projection part too.
function create_projection()
{
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS tab SYNC;
        CREATE TABLE tab UUID '$1' (a UInt64, PROJECTION p (SELECT a ORDER BY a)) ENGINE = MergeTree ORDER BY tuple()
            SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', use_primary_key_cache = 1;"
}
function query_projection()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM tab WHERE a < 50
        SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, use_query_condition_cache = 0"
}
create_projection "$uuid"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab SELECT number + 25 FROM numbers(1000)"
query_projection
$CLICKHOUSE_CLIENT -q "RENAME TABLE tab TO ${CLICKHOUSE_DATABASE}_ordinary.tab3"
create_projection "$uuid"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab SELECT number FROM numbers(1000)"
query_projection

$CLICKHOUSE_CLIENT -q "DROP TABLE tab SYNC"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${CLICKHOUSE_DATABASE}_ordinary SYNC"
