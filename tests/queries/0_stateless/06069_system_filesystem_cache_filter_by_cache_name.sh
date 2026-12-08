#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the `local_disk` disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

cache_path="${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE test_cache_name_filter (key UInt32)
    ENGINE = MergeTree ORDER BY key
    SETTINGS disk = disk(type = 'cache', path = '$cache_path', disk = 'local_disk', max_size = 100_000_000, cache_on_write_operations = 1)"
$CLICKHOUSE_CLIENT --enable_filesystem_cache_on_write_operations=1 -q "INSERT INTO test_cache_name_filter SELECT number FROM numbers(100)"

cache_name=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.disks WHERE cache_path LIKE '%$cache_path'")
segments=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.filesystem_cache WHERE cache_name = '$cache_name'")

# `read_rows` is the number of file segments listed: the filter on `cache_name` must leave out the other caches.
$CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_TEST_UNIQUE_NAME}_selected" -q "SELECT * FROM system.filesystem_cache WHERE cache_name = '$cache_name' FORMAT Null"
$CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_TEST_UNIQUE_NAME}_none" -q "SELECT * FROM system.filesystem_cache WHERE cache_name = 'no_such_cache' FORMAT Null"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
    SELECT $segments > 0, read_rows = $segments FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_selected' AND type = 'QueryFinish';
    SELECT read_rows FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_none' AND type = 'QueryFinish'"
