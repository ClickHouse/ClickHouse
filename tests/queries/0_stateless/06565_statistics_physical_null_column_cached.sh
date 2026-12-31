#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: 'countmin' sketches need a 3rd party library

# A small read uses only the statistics that are already in the cache. It must not wait for those of `s` when it reads the column `s.null`.
# `clickhouse-local` has a cache of its own, which concurrent tests cannot clear.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# 1 if `c = 1` (1% of the rows) runs before `s.null != 0` (all rows). Without statistics the smaller column `s.null` is first.
query="
SELECT position(explain, '__table1.c') > 0 AND position(explain, '__table1.c') < position(explain, 's.null')
FROM (EXPLAIN actions = 1 SELECT k FROM t WHERE \`s.null\` != 0 AND c = 1)
WHERE explain ILIKE '%prewhere filter column%'"

$CLICKHOUSE_LOCAL --multiquery "
SET allow_statistics = 1, use_statistics = 1, materialize_statistics_on_insert = 1, use_statistics_for_part_pruning = 0, max_insert_threads = 1;
SET optimize_move_to_prewhere = 1, allow_reorder_prewhere_conditions = 1, explain_query_plan_default = 'legacy';
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

CREATE TABLE t (k UInt64, s Nullable(UInt8), \`s.null\` UInt8, c UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, auto_statistics_types = 'basic, countmin', prewarm_statistics_cache = 0;
INSERT INTO t SELECT number, 1, 1, sipHash64(number) % 100 FROM numbers(10000);

SELECT 'small read, nothing in the cache'; $query SETTINGS min_marks_per_part_to_load_statistics = 1000000;
SELECT 'large read, loads the statistics'; $query SETTINGS min_marks_per_part_to_load_statistics = 0;
SELECT 'small read, the statistics are in the cache'; $query SETTINGS min_marks_per_part_to_load_statistics = 1000000;
"
