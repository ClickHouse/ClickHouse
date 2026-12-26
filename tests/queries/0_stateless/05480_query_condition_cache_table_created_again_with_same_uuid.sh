#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-ordinary-database, no-replicated-database
# Tag no-fasttest: needs Keeper for ON CLUSTER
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

uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
create "$uuid"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab SELECT number + 100 FROM numbers(100)"
query tab
# The same number of granules, half of the rows match.
create "$uuid"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab SELECT number FROM numbers(100)"
query tab

uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
create "$uuid"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab SELECT number + 100 FROM numbers(100)"
query tab
# More granules than the dropped part had.
create "$uuid"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab SELECT number FROM numbers(1000)"
query tab

# ATTACH with a full definition creates a new table too.
uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
create "$uuid"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab SELECT number + 100 FROM numbers(100)"
query tab
# send_logs_level: the server warns that ATTACH with a full definition is not recommended.
$CLICKHOUSE_CLIENT --send_logs_level=error -q "
    DROP TABLE tab SYNC;
    ATTACH TABLE tab UUID '$uuid' (a UInt64) ENGINE = MergeTree ORDER BY tuple()
        SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';"
$CLICKHOUSE_CLIENT -q "INSERT INTO tab SELECT number FROM numbers(100)"
query tab

# A table created again through ON CLUSTER.
for verb in CREATE ATTACH; do
    uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
    create "$uuid"
    $CLICKHOUSE_CLIENT -q "INSERT INTO tab SELECT number + 100 FROM numbers(100)"
    query tab
    $CLICKHOUSE_CLIENT --send_logs_level=error --distributed_ddl_output_mode=none -q "
        DROP TABLE tab SYNC;
        $verb TABLE tab UUID '$uuid' ON CLUSTER test_shard_localhost (a UInt64) ENGINE = MergeTree ORDER BY tuple()
            SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';"
    $CLICKHOUSE_CLIENT -q "INSERT INTO tab SELECT number FROM numbers(100)"
    query tab
done

$CLICKHOUSE_CLIENT -q "DROP TABLE tab SYNC"
