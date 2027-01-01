#!/usr/bin/env bash
# Tags: no-fasttest

set -e
set -o pipefail

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} --multiquery <<'SQL'
SET materialize_statistics_on_insert = 1;
SET use_top_k_dynamic_filtering = 1;
SET use_query_condition_cache = 0;
SET enable_parallel_replicas = 0;
SET serialize_query_plan = 0;
SET allow_prefetched_read_pool_for_local_filesystem = 0;
SET allow_prefetched_read_pool_for_remote_filesystem = 0;

CREATE TABLE policy_low (k UInt64, x UInt64, visible UInt8)
ENGINE = MergeTree ORDER BY k
SETTINGS auto_statistics_types = 'basic', add_minmax_index_for_numeric_columns = 0;
CREATE TABLE policy_high AS policy_low;
SYSTEM STOP MERGES policy_low;
SYSTEM STOP MERGES policy_high;
INSERT INTO policy_low SELECT number, 1000, 1 FROM numbers(1000);
INSERT INTO policy_high SELECT number, 1000, 1 FROM numbers(1000);
INSERT INTO policy_low
SELECT number + 1000, if(number = 0, 0, 500), number = 0 FROM numbers(1000);
INSERT INTO policy_high
SELECT number + 1000, if(number = 0, 0, 1500), number = 0 FROM numbers(1000);
CREATE ROW POLICY low_visibility ON policy_low USING visible = 1 TO CURRENT_USER;
CREATE ROW POLICY high_visibility ON policy_high USING visible = 1 TO CURRENT_USER;
SQL

# Hidden values must not affect the visible result or the client-visible read count.
${CLICKHOUSE_CLIENT} --multiquery <<'SQL' | jq -cs -r '.[] | [(.data[0] | to_entries[0].value), .data[0].x, .statistics.rows_read] | @tsv'
SELECT 'statistics low', x FROM policy_low ORDER BY x DESC LIMIT 1
SETTINGS max_threads = 1, use_statistics_for_top_k = 1,
         use_top_k_dynamic_filtering = 1, use_query_condition_cache = 0,
         enable_parallel_replicas = 0, serialize_query_plan = 0,
         allow_prefetched_read_pool_for_local_filesystem = 0,
         allow_prefetched_read_pool_for_remote_filesystem = 0 FORMAT JSON;
SELECT 'statistics high', x FROM policy_high ORDER BY x DESC LIMIT 1
SETTINGS max_threads = 1, use_statistics_for_top_k = 1,
         use_top_k_dynamic_filtering = 1, use_query_condition_cache = 0,
         enable_parallel_replicas = 0, serialize_query_plan = 0,
         allow_prefetched_read_pool_for_local_filesystem = 0,
         allow_prefetched_read_pool_for_remote_filesystem = 0 FORMAT JSON;
SELECT 'statistics control low', x FROM policy_low ORDER BY x DESC LIMIT 1
SETTINGS max_threads = 1, use_statistics_for_top_k = 0,
         use_top_k_dynamic_filtering = 1, use_query_condition_cache = 0,
         enable_parallel_replicas = 0, serialize_query_plan = 0,
         allow_prefetched_read_pool_for_local_filesystem = 0,
         allow_prefetched_read_pool_for_remote_filesystem = 0 FORMAT JSON;
SELECT 'statistics control high', x FROM policy_high ORDER BY x DESC LIMIT 1
SETTINGS max_threads = 1, use_statistics_for_top_k = 0,
         use_top_k_dynamic_filtering = 1, use_query_condition_cache = 0,
         enable_parallel_replicas = 0, serialize_query_plan = 0,
         allow_prefetched_read_pool_for_local_filesystem = 0,
         allow_prefetched_read_pool_for_remote_filesystem = 0 FORMAT JSON;
SQL

${CLICKHOUSE_CLIENT} --multiquery <<'SQL'
DROP ROW POLICY low_visibility ON policy_low;
DROP ROW POLICY high_visibility ON policy_high;
DROP TABLE policy_low;
DROP TABLE policy_high;

CREATE TABLE policy_low_mm (k UInt64, x UInt64, visible UInt8)
ENGINE = MergeTree PARTITION BY intDiv(x, 10000) ORDER BY k
SETTINGS auto_statistics_types = '', add_minmax_index_for_numeric_columns = 0;
CREATE TABLE policy_high_mm AS policy_low_mm;
SYSTEM STOP MERGES policy_low_mm;
SYSTEM STOP MERGES policy_high_mm;
INSERT INTO policy_low_mm SELECT number, 1000, 1 FROM numbers(1000);
INSERT INTO policy_high_mm SELECT number, 1000, 1 FROM numbers(1000);
INSERT INTO policy_low_mm
SELECT number + 1000, if(number = 0, 0, 500), number = 0 FROM numbers(1000);
INSERT INTO policy_high_mm
SELECT number + 1000, if(number = 0, 0, 15000), number = 0 FROM numbers(1000);
CREATE ROW POLICY low_visibility_mm ON policy_low_mm USING visible = 1 TO CURRENT_USER;
CREATE ROW POLICY high_visibility_mm ON policy_high_mm USING visible = 1 TO CURRENT_USER;
SQL

${CLICKHOUSE_CLIENT} --multiquery <<'SQL' | jq -cs -r '.[] | [(.data[0] | to_entries[0].value), .data[0].x, .statistics.rows_read] | @tsv'
SELECT 'minmax low', x FROM policy_low_mm ORDER BY x DESC LIMIT 1
SETTINGS max_threads = 1, use_statistics_for_top_k = 1,
         use_top_k_dynamic_filtering = 1, use_query_condition_cache = 0,
         enable_parallel_replicas = 0, serialize_query_plan = 0,
         allow_prefetched_read_pool_for_local_filesystem = 0,
         allow_prefetched_read_pool_for_remote_filesystem = 0 FORMAT JSON;
SELECT 'minmax high', x FROM policy_high_mm ORDER BY x DESC LIMIT 1
SETTINGS max_threads = 1, use_statistics_for_top_k = 1,
         use_top_k_dynamic_filtering = 1, use_query_condition_cache = 0,
         enable_parallel_replicas = 0, serialize_query_plan = 0,
         allow_prefetched_read_pool_for_local_filesystem = 0,
         allow_prefetched_read_pool_for_remote_filesystem = 0 FORMAT JSON;
SELECT 'minmax control low', x FROM policy_low_mm ORDER BY x DESC LIMIT 1
SETTINGS max_threads = 1, use_statistics_for_top_k = 0,
         use_top_k_dynamic_filtering = 1, use_query_condition_cache = 0,
         enable_parallel_replicas = 0, serialize_query_plan = 0,
         allow_prefetched_read_pool_for_local_filesystem = 0,
         allow_prefetched_read_pool_for_remote_filesystem = 0 FORMAT JSON;
SELECT 'minmax control high', x FROM policy_high_mm ORDER BY x DESC LIMIT 1
SETTINGS max_threads = 1, use_statistics_for_top_k = 0,
         use_top_k_dynamic_filtering = 1, use_query_condition_cache = 0,
         enable_parallel_replicas = 0, serialize_query_plan = 0,
         allow_prefetched_read_pool_for_local_filesystem = 0,
         allow_prefetched_read_pool_for_remote_filesystem = 0 FORMAT JSON;
SQL

${CLICKHOUSE_CLIENT} --multiquery <<'SQL'
DROP ROW POLICY low_visibility_mm ON policy_low_mm;
DROP ROW POLICY high_visibility_mm ON policy_high_mm;
DROP TABLE policy_low_mm;
DROP TABLE policy_high_mm;
SQL
