#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./cache.lib
. "$CUR_DIR"/cache.lib

CACHE_NAME='local_disk_cached'

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_fetch_r1 SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_fetch_r2 SYNC"

drop_filesystem_cache $CACHE_NAME

echo 'A part fetched from another replica is written through to the filesystem cache'
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_fetch_r1 (x UInt64, s String) ENGINE = ReplicatedMergeTree('/clickhouse/{database}/t_fetch', 'r1') ORDER BY x
    SETTINGS storage_policy = 'local_disk_cached', min_bytes_for_wide_part = 0"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_fetch_r2 (x UInt64, s String) ENGINE = ReplicatedMergeTree('/clickhouse/{database}/t_fetch', 'r2') ORDER BY x
    SETTINGS storage_policy = 'local_disk_cached', min_bytes_for_wide_part = 0"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP MERGES t_fetch_r1"
${CLICKHOUSE_CLIENT} --query "SYSTEM STOP FETCHES t_fetch_r2"
${CLICKHOUSE_CLIENT} --query "INSERT INTO t_fetch_r1 SELECT number, repeat('r', 40) FROM numbers(20000)"
size_before=$(${CLICKHOUSE_CLIENT} --query "SELECT current_size FROM system.filesystem_cache_settings WHERE cache_name = '$CACHE_NAME'")
${CLICKHOUSE_CLIENT} --query "SYSTEM START FETCHES t_fetch_r2"
${CLICKHOUSE_CLIENT} --query "SYSTEM SYNC REPLICA t_fetch_r2"
size_after=$(${CLICKHOUSE_CLIENT} --query "SELECT current_size FROM system.filesystem_cache_settings WHERE cache_name = '$CACHE_NAME'")
test "$size_after" -gt "$size_before" && echo 'cache grew after fetch' || echo "cache did not grow: before=$size_before after=$size_after"

${CLICKHOUSE_CLIENT} --query "SELECT count(), sum(x) FROM t_fetch_r2"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t_fetch_r1 SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE t_fetch_r2 SYNC"
drop_filesystem_cache $CACHE_NAME
