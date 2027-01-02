#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The indexes of the 4 parts do not fit in the cache. Each query must load each of them once.
fill()
{
    echo "CREATE TABLE $1 (k String, v UInt64) ENGINE = $2 ORDER BY k SETTINGS index_granularity = 1, use_primary_key_cache = 1, primary_key_lazy_load = 1;"
    echo "SYSTEM STOP MERGES $1;"
    for i in 0 1 2 3; do
        echo "INSERT INTO $1 SELECT char(65 + number % 26), number FROM numbers($i * 1000, 1000) SETTINGS optimize_on_insert = 0;"
    done
}

$CLICKHOUSE_LOCAL --query "
$(fill t MergeTree)
$(fill r ReplacingMergeTree)
SYSTEM UNLOAD PRIMARY KEY;
SYSTEM CLEAR PRIMARY INDEX CACHE;

SET max_threads = 1, optimize_read_in_order = 1, read_in_order_use_virtual_row = 1, query_plan_optimize_lazy_materialization = 0;

SELECT k FROM t ORDER BY k LIMIT 4;
SELECT event, value FROM system.events WHERE event = 'LoadedPrimaryIndexFiles';

SELECT k FROM r FINAL ORDER BY k LIMIT 4;
SELECT event, value FROM system.events WHERE event = 'LoadedPrimaryIndexFiles';
" -- --primary_index_cache_size=20000
