#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the `local_disk` disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

cache_path="${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS test_cache_name_filter"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE test_cache_name_filter (key UInt32, value String)
    ENGINE = MergeTree ORDER BY key
    SETTINGS disk = disk(type = 'cache', path = '$cache_path', disk = 'local_disk', max_size = 100_000_000, cache_on_write_operations = 1)"
$CLICKHOUSE_CLIENT -q "SYSTEM STOP MERGES test_cache_name_filter"
$CLICKHOUSE_CLIENT --enable_filesystem_cache_on_write_operations=1 -q "INSERT INTO test_cache_name_filter SELECT number, toString(number) FROM numbers(100)"

cache_name=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.disks WHERE cache_path LIKE '%$cache_path'")

echo 'Filter by cache_name returns the segments of that cache'
$CLICKHOUSE_CLIENT -q "SELECT count() > 0 FROM system.filesystem_cache WHERE cache_name = '$cache_name'"
$CLICKHOUSE_CLIENT -q "SELECT count() > 0 FROM system.filesystem_cache WHERE cache_name = '$cache_name' AND size > 0"
$CLICKHOUSE_CLIENT -q "SELECT count() > 0 FROM system.filesystem_cache WHERE cache_name IN (SELECT name FROM system.disks WHERE cache_path LIKE '%$cache_path')"
$CLICKHOUSE_CLIENT -q "SELECT (SELECT count() FROM system.filesystem_cache WHERE cache_name = '$cache_name') = (SELECT countIf(cache_name = '$cache_name') FROM system.filesystem_cache)"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.filesystem_cache WHERE cache_name = '$cache_name' AND cache_name != '$cache_name'"

echo 'Only the segments of the selected cache are read'
segments=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.filesystem_cache WHERE cache_name = '$cache_name'")
selected_query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_selected"
$CLICKHOUSE_CLIENT --query_id "$selected_query_id" -q "SELECT * FROM system.filesystem_cache WHERE cache_name = '$cache_name' FORMAT Null"

echo 'No segments are read when no cache is selected'
none_query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_none"
$CLICKHOUSE_CLIENT --query_id "$none_query_id" -q "SELECT * FROM system.filesystem_cache WHERE cache_name = 'no_such_cache_$cache_path' FORMAT Null"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
    SELECT read_rows = $segments FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '$selected_query_id' AND type = 'QueryFinish';
    SELECT read_rows FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '$none_query_id' AND type = 'QueryFinish'"

$CLICKHOUSE_CLIENT -q "DROP TABLE test_cache_name_filter"
