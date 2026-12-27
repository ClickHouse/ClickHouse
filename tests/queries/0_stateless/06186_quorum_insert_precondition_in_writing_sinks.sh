#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree, no-simple-replicated-merge-tree
# Tag no-simple-replicated-merge-tree: the test counts the requests of `ReplicatedMergeTree` to Keeper
# Tag no-replicated-database: the replicas are created with explicit replica names
# Tag no-shared-merge-tree: no quorum

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Pin the number of parallel insert streams (as 04652 does) and keep the insert-time Keeper fault
# injection, whose retries repeat the requests, out of the counts.
SETTINGS="--max_threads=8 --max_insert_threads=8 --max_threads_min_free_memory_per_thread=0 --max_insert_threads_min_free_memory_per_thread=0 --insert_quorum=2 --insert_quorum_parallel=1 --insert_keeper_fault_injection_probability=0"

for r in 1 2 3; do
    $CLICKHOUSE_CLIENT -q "CREATE TABLE quorum_precondition_r$r (k UInt64, v String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/test_quorum_precondition', 'r$r') ORDER BY k"
done
replicas_path="/clickhouse/tables/$CLICKHOUSE_DATABASE/test_quorum_precondition/replicas"

# The INSERT writes through eight sinks.
$CLICKHOUSE_CLIENT $SETTINGS --async_insert=0 -q "EXPLAIN PIPELINE INSERT INTO quorum_precondition_r1 SELECT 1, 'a'" | grep -c "ReplicatedMergeTreeSink"

# One row reaches one of them, and only that sink checks the quorum.
sync_query_id="${CLICKHOUSE_DATABASE}_sync_${RANDOM}${RANDOM}"
$CLICKHOUSE_CLIENT $SETTINGS --async_insert=0 --query_id="$sync_query_id" -q "INSERT INTO quorum_precondition_r1 SELECT 1, 'a'"

# An asynchronous insert is flushed through one sink, which still checks.
async_query_id="${CLICKHOUSE_DATABASE}_async_${RANDOM}${RANDOM}"
$CLICKHOUSE_CLIENT $SETTINGS --async_insert=1 --wait_for_async_insert=1 --query_id="$async_query_id" -q "INSERT INTO quorum_precondition_r1 VALUES (2, 'b')"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS zookeeper_log, asynchronous_insert_log"

$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper_log WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$sync_query_id' AND type = 'Request' AND op_num = 'List' AND path = '$replicas_path'"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper_log WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'Request' AND op_num = 'List' AND path = '$replicas_path' AND query_id IN (SELECT flush_query_id FROM system.asynchronous_insert_log WHERE event_date >= yesterday() AND query_id = '$async_query_id')"

$CLICKHOUSE_CLIENT -q "SELECT count() FROM quorum_precondition_r1"

# An INSERT without rows does not check the quorum, so it does not fail even though the quorum cannot be met.
empty_query_id="${CLICKHOUSE_DATABASE}_empty_${RANDOM}${RANDOM}"
$CLICKHOUSE_CLIENT --query_id="$empty_query_id" -q "INSERT INTO quorum_precondition_r1 SETTINGS insert_quorum = 4, insert_quorum_parallel = 1, async_insert = 0, max_insert_threads = 8, insert_keeper_fault_injection_probability = 0 SELECT 1, 'a' WHERE 0"

# A materialized view target rejects the INSERT before the source table writes anything.
$CLICKHOUSE_CLIENT -q "CREATE TABLE quorum_precondition_src (k UInt64, v String) ENGINE = MergeTree ORDER BY k"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW quorum_precondition_mv TO quorum_precondition_r1 AS SELECT k, v FROM quorum_precondition_src"
$CLICKHOUSE_CLIENT -q "INSERT INTO quorum_precondition_src SETTINGS insert_quorum = 4, insert_quorum_parallel = 1, async_insert = 0, wait_for_part_commit_in_dependent_materialized_views = 1, materialized_views_ignore_errors = 0, insert_keeper_fault_injection_probability = 0 VALUES (3, 'c')" 2>&1 | grep -q "TOO_FEW_LIVE_REPLICAS" && echo "TOO_FEW_LIVE_REPLICAS"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM quorum_precondition_src"

# A materialized view target behind an Alias table also rejects the INSERT before the source table writes anything.
$CLICKHOUSE_CLIENT -q "CREATE TABLE quorum_precondition_alias ENGINE = Alias('quorum_precondition_r1')"
$CLICKHOUSE_CLIENT -q "CREATE TABLE quorum_precondition_alias_src (k UInt64, v String) ENGINE = MergeTree ORDER BY k"
$CLICKHOUSE_CLIENT -q "CREATE MATERIALIZED VIEW quorum_precondition_alias_mv TO quorum_precondition_alias AS SELECT k, v FROM quorum_precondition_alias_src"
$CLICKHOUSE_CLIENT -q "INSERT INTO quorum_precondition_alias_src SETTINGS insert_quorum = 4, insert_quorum_parallel = 1, async_insert = 0, wait_for_part_commit_in_dependent_materialized_views = 1, materialized_views_ignore_errors = 0, insert_keeper_fault_injection_probability = 0 VALUES (4, 'd')" 2>&1 | grep -q "TOO_FEW_LIVE_REPLICAS" && echo "TOO_FEW_LIVE_REPLICAS"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM quorum_precondition_alias_src"

# The targets of a TimeSeries table all check before any of them is written.
ts_tags_cols="(id UUID, metric_name LowCardinality(String), tags Map(LowCardinality(String), String))"
for r in 1 2; do
    $CLICKHOUSE_CLIENT -q "CREATE TABLE quorum_precondition_ts_tags_r$r $ts_tags_cols ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{database}/test_quorum_precondition_ts_tags', 'r$r') ORDER BY (metric_name, id)"
done
$CLICKHOUSE_CLIENT -q "CREATE TABLE quorum_precondition_ts_samples (id UUID, timestamp DateTime64(3), value Float64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/test_quorum_precondition_ts_samples', 'r1') ORDER BY (id, timestamp)"
$CLICKHOUSE_CLIENT -q "CREATE TABLE quorum_precondition_ts_metrics (metric_family String, type LowCardinality(String), unit LowCardinality(String), help String) ENGINE = ReplacingMergeTree ORDER BY metric_family"
$CLICKHOUSE_CLIENT --allow_experimental_time_series_table=1 -q "CREATE TABLE quorum_precondition_ts ENGINE = TimeSeries SETTINGS version = 9 SAMPLES quorum_precondition_ts_samples TAGS quorum_precondition_ts_tags_r1 METRIC FAMILIES quorum_precondition_ts_metrics"
$CLICKHOUSE_CLIENT --allow_experimental_time_series_table=1 -q "INSERT INTO quorum_precondition_ts (metric_name, tags, samples) SETTINGS insert_quorum = 2, insert_quorum_parallel = 1, async_insert = 0, insert_keeper_fault_injection_probability = 0 VALUES ('m', map('env', 'a'), [(toDateTime64('2100-01-01 00:00:00', 3), 1.)])" 2>&1 | grep -q "TOO_FEW_LIVE_REPLICAS" && echo "TOO_FEW_LIVE_REPLICAS"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM quorum_precondition_ts_tags_r1"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS zookeeper_log"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.zookeeper_log WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$empty_query_id' AND type = 'Request' AND op_num = 'List' AND path = '$replicas_path'"

$CLICKHOUSE_CLIENT -q "DROP TABLE quorum_precondition_ts"
$CLICKHOUSE_CLIENT -q "DROP TABLE quorum_precondition_ts_metrics"
$CLICKHOUSE_CLIENT -q "DROP TABLE quorum_precondition_ts_samples SYNC"
$CLICKHOUSE_CLIENT -q "DROP TABLE quorum_precondition_ts_tags_r1 SYNC"
$CLICKHOUSE_CLIENT -q "DROP TABLE quorum_precondition_ts_tags_r2 SYNC"
$CLICKHOUSE_CLIENT -q "DROP TABLE quorum_precondition_alias_mv"
$CLICKHOUSE_CLIENT -q "DROP TABLE quorum_precondition_alias_src"
$CLICKHOUSE_CLIENT -q "DROP TABLE quorum_precondition_alias"
$CLICKHOUSE_CLIENT -q "DROP TABLE quorum_precondition_mv"
$CLICKHOUSE_CLIENT -q "DROP TABLE quorum_precondition_src"

for r in 1 2 3; do
    $CLICKHOUSE_CLIENT -q "DROP TABLE quorum_precondition_r$r SYNC"
done
