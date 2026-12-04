#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, shard
# no-parallel: uses the global shard_0 / shard_1 databases of test_cluster_two_shards_different_databases.
# no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A range function is evaluated on the shards only if each series is on one shard. Either way the answer equals one local table's.

CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --enable_time_series_table 1"

$CLICKHOUSE_CLIENT -q "
    SET distributed_foreground_insert = 1;
    DROP DATABASE IF EXISTS shard_0;
    DROP DATABASE IF EXISTS shard_1;
    CREATE DATABASE shard_0;
    CREATE DATABASE shard_1;
    CREATE TABLE shard_0.ts_by_series ENGINE = TimeSeries;
    CREATE TABLE shard_1.ts_by_series ENGINE = TimeSeries;
    CREATE TABLE shard_0.ts_split ENGINE = TimeSeries;
    CREATE TABLE shard_1.ts_split ENGINE = TimeSeries;
    -- The key reads a tag only, so each series is on one shard.
    CREATE TABLE ts_by_series AS shard_0.ts_by_series
        ENGINE = Distributed(test_cluster_two_shards_different_databases, '', ts_by_series, cityHash64(tags['host']));
    -- A row of 2 samples goes to one shard and a row of 3 samples to the other, so each series is split.
    CREATE TABLE ts_split AS shard_0.ts_split
        ENGINE = Distributed(test_cluster_two_shards_different_databases, '', ts_split, length(samples));
    CREATE TABLE ts_all ENGINE = TimeSeries;

    INSERT INTO ts_all (metric_name, tags, samples) VALUES
        ('m', map('job', 'a', 'host', 'h1'), [(toDateTime64(100, 3), 1), (toDateTime64(110, 3), 3), (toDateTime64(120, 3), 6), (toDateTime64(130, 3), 2), (toDateTime64(140, 3), 5)]),
        ('m', map('job', 'a', 'host', 'h2'), [(toDateTime64(100, 3), 10), (toDateTime64(110, 3), 20), (toDateTime64(120, 3), 30), (toDateTime64(130, 3), 40), (toDateTime64(140, 3), 50)]),
        ('m', map('job', 'b', 'host', 'h3'), [(toDateTime64(100, 3), 100), (toDateTime64(110, 3), 150), (toDateTime64(120, 3), 175), (toDateTime64(130, 3), 300), (toDateTime64(140, 3), 310)]),
        ('m', map('job', 'b', 'host', 'h4'), [(toDateTime64(100, 3), 7), (toDateTime64(110, 3), 7), (toDateTime64(120, 3), 8), (toDateTime64(130, 3), 9), (toDateTime64(140, 3), 1)]);
    INSERT INTO ts_by_series (metric_name, tags, samples) SELECT metric_name, tags, samples FROM ts_all;
    INSERT INTO ts_split (metric_name, tags, samples) SELECT metric_name, tags, arraySlice(samples, 1, 2) FROM ts_all;
    INSERT INTO ts_split (metric_name, tags, samples) SELECT metric_name, tags, arraySlice(samples, 3) FROM ts_all;
"

echo "--- most shards holding one series of ts_by_series, least shards holding one series of ts_split ---"
$CLICKHOUSE_CLIENT -q "SELECT max(shards) FROM (SELECT uniqExact(_shard_num) AS shards FROM ts_by_series GROUP BY tags)"
$CLICKHOUSE_CLIENT -q "SELECT min(shards) FROM (SELECT uniqExact(_shard_num) AS shards FROM ts_split GROUP BY tags)"

queries=(
    'm'
    'rate(m[40s])'
    'increase(m[40s])'
    'max_over_time(m[30s])'
    'count_over_time(m[1m])'
    'last_over_time(m[30s] offset 10s)'
    'rate(m[40s] @ 130)'
    'sum by (job) (rate(m[40s]))'
    'timestamp(m)'
    'quantile_over_time(0.5, m[1m])'
)

cases=()
equal=()
for table in ts_by_series ts_split; do
    for query in "${queries[@]}"; do
        cases+=("$table	$query")
        equal+=("$($CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_DATABASE}_pushdown_${#equal[@]}" -q "
            SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQueryRange($table, '$query', 100, 160, 10) ORDER BY ALL))
                 = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQueryRange(ts_all, '$query', 100, 160, 10) ORDER BY ALL)),
                   (SELECT count() FROM prometheusQueryRange(ts_all, '$query', 100, 160, 10))
            SETTINGS optimize_distributed_group_by_sharding_key = 1")")
    done
done

cases+=("ts_by_series	rate(m[40s]) with optimize_distributed_group_by_sharding_key = 0")
equal+=("$($CLICKHOUSE_CLIENT --query_id "${CLICKHOUSE_DATABASE}_pushdown_${#equal[@]}" -q "
    SELECT (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQueryRange(ts_by_series, 'rate(m[40s])', 100, 160, 10) ORDER BY ALL))
         = (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQueryRange(ts_all, 'rate(m[40s])', 100, 160, 10) ORDER BY ALL)),
           (SELECT count() FROM prometheusQueryRange(ts_all, 'rate(m[40s])', 100, 160, 10))
    SETTINGS optimize_distributed_group_by_sharding_key = 0")")

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"

# The queries to the shards run in the databases shard_0 and shard_1, not in $CLICKHOUSE_DATABASE,
# so they are found by the initial query id, which starts with the name of the test database.
echo "--- table, query, equal to one local table, its series, queries to the shards, the shards evaluated the function ---"
for i in "${!cases[@]}"; do
    echo -n "${cases[$i]}	${equal[$i]}	"
    $CLICKHOUSE_CLIENT -q "
        SELECT count() > 0, countIf(query LIKE '%ToGrid%') > 0 FROM system.query_log
        WHERE event_date >= yesterday() AND initial_query_id = '${CLICKHOUSE_DATABASE}_pushdown_$i'
            AND NOT is_initial_query AND type = 'QueryFinish'"
done

$CLICKHOUSE_CLIENT -q "
    DROP TABLE ts_by_series;
    DROP TABLE ts_split;
    DROP TABLE ts_all;
    DROP DATABASE shard_0;
    DROP DATABASE shard_1;
"
