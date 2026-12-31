#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The indexes of the 4 parts do not fit in the cache, each must be loaded once.
$CLICKHOUSE_LOCAL --query "
CREATE TABLE t (k String, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1, use_primary_key_cache = 1, primary_key_lazy_load = 1;
SYSTEM STOP MERGES t;
INSERT INTO t SELECT leftPad(toString(number), 256, '0'), number FROM numbers(0, 1000);
INSERT INTO t SELECT leftPad(toString(number), 256, '0'), number FROM numbers(1000, 1000);
INSERT INTO t SELECT leftPad(toString(number), 256, '0'), number FROM numbers(2000, 1000);
INSERT INTO t SELECT leftPad(toString(number), 256, '0'), number FROM numbers(3000, 1000);
SYSTEM UNLOAD PRIMARY KEY t;
SYSTEM CLEAR PRIMARY INDEX CACHE;

SELECT toUInt64(k), v FROM t ORDER BY k LIMIT 4
SETTINGS max_threads = 1, optimize_read_in_order = 1, read_in_order_use_virtual_row = 1, query_plan_optimize_lazy_materialization = 0;

SELECT event, value FROM system.events WHERE event = 'LoadedPrimaryIndexFiles';
" -- --primary_index_cache_size=100000
