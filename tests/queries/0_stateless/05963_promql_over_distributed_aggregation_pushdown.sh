#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, shard
# no-parallel: uses the global shard_0 / shard_1 databases of test_cluster_two_shards_different_databases.
# no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With each series on one shard the shards also aggregate their series. Either way the answer equals one local table's.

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

    -- h2 has a stale marker at 130, so instant selectors don't see it at 130.
    INSERT INTO ts_all (metric_name, tags, samples) VALUES
        ('m', map('job', 'a', 'host', 'h1'), [(toDateTime64(100, 3), 1), (toDateTime64(110, 3), 3), (toDateTime64(120, 3), 6), (toDateTime64(130, 3), 2), (toDateTime64(140, 3), 5)]),
        ('m', map('job', 'a', 'host', 'h2'), [(toDateTime64(100, 3), 10), (toDateTime64(110, 3), 20), (toDateTime64(120, 3), 30), (toDateTime64(130, 3), reinterpretAsFloat64(toUInt64(9218868437227405314))), (toDateTime64(140, 3), 50)]),
        ('m', map('job', 'b', 'host', 'h3'), [(toDateTime64(100, 3), 100), (toDateTime64(110, 3), 150), (toDateTime64(120, 3), 175), (toDateTime64(130, 3), 300), (toDateTime64(140, 3), 310)]),
        ('m', map('job', 'b', 'host', 'h4'), [(toDateTime64(100, 3), 7), (toDateTime64(110, 3), 7), (toDateTime64(120, 3), 8), (toDateTime64(130, 3), 9), (toDateTime64(140, 3), 1)]),
        ('n', map('job', 'a', 'host', 'h5'), [(toDateTime64(100, 3), 4), (toDateTime64(110, 3), 8), (toDateTime64(120, 3), 12), (toDateTime64(130, 3), 16), (toDateTime64(140, 3), 20)]);
    INSERT INTO ts_by_series (metric_name, tags, samples) SELECT metric_name, tags, samples FROM ts_all;
    INSERT INTO ts_split (metric_name, tags, samples) SELECT metric_name, tags, arraySlice(samples, 1, 2) FROM ts_all;
    INSERT INTO ts_split (metric_name, tags, samples) SELECT metric_name, tags, arraySlice(samples, 3) FROM ts_all;
"

queries=(
    'sum(m)'
    'sum by (job) (rate(m[40s]))'
    'count by (job) (m)'
    'avg without (host) (m)'
    'max by (job) (increase(m[40s]))'
    'min(m)'
    'stddev by (job) (m)'
    'stdvar(rate(m[40s]))'
    'group by (job) (m)'
    'sum by (job) (m) * 2'
    'sum by (job) (rate({__name__=~"m|n"}[40s]))'
    'topk(1, m)'
)

# Partial sums can differ in the last bits of a float, so the values are rounded.
result() { echo "SELECT groupArray(tuple(tags, arrayMap(s -> (s.1, round(s.2, 9)), samples))) FROM (SELECT * FROM prometheusQueryRange($1, '$2', 100, 160, 10) ORDER BY ALL)"; }

# Whether the answer equals one local table's and the number of its series. The log comment marks the queries to the shards.
check() { echo "
    SELECT ($(result "$1" "$2")) = ($(result ts_all "$2")),
           (SELECT count() FROM prometheusQueryRange(ts_all, '$2', 100, 160, 10))
    SETTINGS optimize_distributed_group_by_sharding_key = 1, log_comment = '${CLICKHOUSE_DATABASE}_aggregation_${#cases[@]}';"; }

# One client runs all the checks, as starting a client takes most of the time of a check.
cases=()
checks=""
for table in ts_by_series ts_split; do
    for query in "${queries[@]}"; do
        checks+=$(check "$table" "$query")
        cases+=("$table	$query")
    done
done
equal=$($CLICKHOUSE_CLIENT -q "$checks")

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"

# The queries to the shards run in the databases shard_0 and shard_1, not in $CLICKHOUSE_DATABASE,
# so they are found by the log comment, which starts with the name of the test database.
shards=$($CLICKHOUSE_CLIENT -q "
    SELECT countIf(query LIKE '%ToGrid%') > 0, countIf(query LIKE '%ForEachState%') > 0
    FROM numbers(${#cases[@]}) AS cases
    LEFT JOIN
    (
        SELECT toUInt64(substring(log_comment, length('${CLICKHOUSE_DATABASE}_aggregation_') + 1)) AS number, query FROM system.query_log
        WHERE event_date >= yesterday() AND startsWith(log_comment, '${CLICKHOUSE_DATABASE}_aggregation_')
            AND NOT is_initial_query AND type = 'QueryFinish'
    ) AS shard_queries USING number
    GROUP BY number
    ORDER BY number")

echo "--- table, query, equal to one local table, its series, the shards evaluated range functions, the shards aggregated ---"
paste <(printf '%s\n' "${cases[@]}") <(echo "$equal") <(echo "$shards")

$CLICKHOUSE_CLIENT -q "
    DROP TABLE ts_by_series;
    DROP TABLE ts_split;
    DROP TABLE ts_all;
    DROP DATABASE shard_0;
    DROP DATABASE shard_1;
"
