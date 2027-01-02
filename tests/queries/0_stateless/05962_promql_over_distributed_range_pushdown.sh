#!/usr/bin/env bash
# Tags: long, no-parallel, no-fasttest, shard
# no-parallel: uses the global shard_0 / shard_1 databases of test_cluster_two_shards_different_databases.
# no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
# long: eight TimeSeries tables and many PromQL queries take about 150 s under ASan.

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
    CREATE TABLE shard_0.ts_by_tag ENGINE = TimeSeries;
    CREATE TABLE shard_1.ts_by_tag ENGINE = TimeSeries;
    CREATE TABLE shard_0.ts_split ENGINE = TimeSeries;
    CREATE TABLE shard_1.ts_split ENGINE = TimeSeries;
    CREATE TABLE shard_0.ts_by_tags ENGINE = TimeSeries;
    CREATE TABLE shard_1.ts_by_tags ENGINE = TimeSeries;
    -- The key reads a label of the normalized tags only, so each series is on one shard.
    CREATE TABLE ts_by_series AS shard_0.ts_by_series
        ENGINE = Distributed(test_cluster_two_shards_different_databases, '', ts_by_series, cityHash64(timeSeriesTagsToMap(tags)['host']));
    -- The key reads a label of the tags as inserted, which can differ for one series: map('host', '', 'host', 'a') reads ''.
    CREATE TABLE ts_by_tag AS shard_0.ts_by_tag
        ENGINE = Distributed(test_cluster_two_shards_different_databases, '', ts_by_tag, cityHash64(tags['host']));
    -- A row of 2 samples goes to one shard and a row of 3 samples to the other, so each series is split.
    CREATE TABLE ts_split AS shard_0.ts_split
        ENGINE = Distributed(test_cluster_two_shards_different_databases, '', ts_split, length(samples));
    -- The key reads the tags as inserted, which can differ for one series: an empty tag is dropped on insertion.
    CREATE TABLE ts_by_tags AS shard_0.ts_by_tags
        ENGINE = Distributed(test_cluster_two_shards_different_databases, '', ts_by_tags, length(tags));
    CREATE TABLE ts_all ENGINE = TimeSeries;

    INSERT INTO ts_all (metric_name, tags, samples) VALUES
        ('m', map('job', 'a', 'host', 'h1'), [(toDateTime64(100, 3), 1), (toDateTime64(110, 3), 3), (toDateTime64(120, 3), 6), (toDateTime64(130, 3), 2), (toDateTime64(140, 3), 5)]),
        ('m', map('job', 'a', 'host', 'h2'), [(toDateTime64(100, 3), 10), (toDateTime64(110, 3), 20), (toDateTime64(120, 3), 30), (toDateTime64(130, 3), 40), (toDateTime64(140, 3), 50)]),
        ('m', map('job', 'b', 'host', 'h3'), [(toDateTime64(100, 3), 100), (toDateTime64(110, 3), 150), (toDateTime64(120, 3), 175), (toDateTime64(130, 3), 300), (toDateTime64(140, 3), 310)]),
        ('m', map('job', 'b', 'host', 'h4'), [(toDateTime64(100, 3), 7), (toDateTime64(110, 3), 7), (toDateTime64(120, 3), 8), (toDateTime64(130, 3), 9), (toDateTime64(140, 3), 1)]);
    INSERT INTO ts_by_series (metric_name, tags, samples) SELECT metric_name, tags, samples FROM ts_all;
    INSERT INTO ts_by_tag (metric_name, tags, samples) SELECT metric_name, tags, samples FROM ts_all;
    INSERT INTO ts_split (metric_name, tags, samples) SELECT metric_name, tags, arraySlice(samples, 1, 2) FROM ts_all;
    INSERT INTO ts_split (metric_name, tags, samples) SELECT metric_name, tags, arraySlice(samples, 3) FROM ts_all;
    INSERT INTO ts_by_tags (metric_name, tags, samples) SELECT metric_name, tags, arraySlice(samples, 1, 2) FROM ts_all;
    INSERT INTO ts_by_tags (metric_name, tags, samples) SELECT metric_name, mapConcat(tags, map('empty', '')), arraySlice(samples, 3) FROM ts_all;
"

# One series, whose second row has an empty duplicate of its label.
for table in ts_all ts_by_series ts_by_tag; do
    $CLICKHOUSE_CLIENT --distributed_foreground_insert 1 -q "
        INSERT INTO $table (metric_name, tags, samples) VALUES
            ('dup', map('host', 'a'), [(toDateTime64(100, 3), 1), (toDateTime64(110, 3), 2)]),
            ('dup', map('host', '', 'host', 'a'), [(toDateTime64(120, 3), 3), (toDateTime64(130, 3), 4)])"
done

echo "--- most shards holding one series of ts_by_series, least shards holding one series of ts_split and of ts_by_tags, shards holding dup in ts_by_tag ---"
# Each shard would group only its own rows if the grouping trusted the sharding key.
$CLICKHOUSE_CLIENT --optimize_distributed_group_by_sharding_key 0 -q "
    SELECT max(shards) FROM (SELECT uniqExact(_shard_num) AS shards FROM ts_by_series GROUP BY tags);
    SELECT min(shards) FROM (SELECT uniqExact(_shard_num) AS shards FROM ts_split GROUP BY tags);
    SELECT min(shards) FROM (SELECT uniqExact(_shard_num) AS shards FROM ts_by_tags GROUP BY tags);
    SELECT uniqExact(_shard_num) FROM ts_by_tag WHERE metric_name = 'dup';
"

# The pushdown evaluates the range functions the same way, so a representative set of them is enough.
queries=(
    'rate(m[40s])'
    'increase(m[40s])'
    'max_over_time(m[30s])'
    'last_over_time(m[30s] offset 10s)'
    'rate(m[40s] @ 130)'
    'sum by (job) (rate(m[40s]))'
)
# ts_split spreads the series over the shards, so its range functions are not pushed down.
queries_not_pushed_down=(
    'rate(m[40s])'
    'increase(m[40s])'
)

# Whether the answer equals one local table's and the number of its series. The log comment marks the queries to the shards.
check() { echo "
    WITH (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQueryRange($1, '$2', start_time = 100, end_time = 160, step = 10) ORDER BY ALL)) AS answer,
         (SELECT groupArray(tuple(*)) FROM (SELECT * FROM prometheusQueryRange(ts_all, '$2', start_time = 100, end_time = 160, step = 10) ORDER BY ALL)) AS expected
    SELECT answer = expected, length(expected)
    SETTINGS optimize_distributed_group_by_sharding_key = $3, log_comment = '${CLICKHOUSE_DATABASE}_pushdown_${#cases[@]}';"; }

# One client runs all the checks, as starting a client takes most of the time of a check.
cases=()
checks=""
for query in "${queries[@]}"; do
    checks+=$(check ts_by_series "$query" 1)
    cases+=("ts_by_series	$query")
done
for query in "${queries_not_pushed_down[@]}"; do
    checks+=$(check ts_split "$query" 1)
    cases+=("ts_split	$query")
done
checks+=$(check ts_by_tags 'rate(m[40s])' 1)
cases+=("ts_by_tags	rate(m[40s])")
checks+=$(check ts_by_series 'rate(m[40s])' 0)
cases+=("ts_by_series	rate(m[40s]) with optimize_distributed_group_by_sharding_key = 0")
for query in 'dup' 'rate(dup[60s])'; do
    checks+=$(check ts_by_series "$query" 1)
    cases+=("ts_by_series	$query")
done
for query in 'm' 'rate(m[40s])' 'dup' 'rate(dup[60s])'; do
    checks+=$(check ts_by_tag "$query" 1)
    cases+=("ts_by_tag	$query")
done
equal=$($CLICKHOUSE_CLIENT -q "$checks")

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"

# The queries to the shards run in the databases shard_0 and shard_1, not in $CLICKHOUSE_DATABASE,
# so they are found by the log comment, which starts with the name of the test database.
shards=$($CLICKHOUSE_CLIENT -q "
    SELECT countIf(query != '') > 0, countIf(query LIKE '%ToGrid%') > 0
    FROM numbers(${#cases[@]}) AS cases
    LEFT JOIN
    (
        SELECT toUInt64(substring(log_comment, length('${CLICKHOUSE_DATABASE}_pushdown_') + 1)) AS number, query FROM system.query_log
        WHERE event_date >= yesterday() AND startsWith(log_comment, '${CLICKHOUSE_DATABASE}_pushdown_')
            AND NOT is_initial_query AND type = 'QueryFinish'
    ) AS shard_queries USING number
    GROUP BY number
    ORDER BY number")

echo "--- table, query, equal to one local table, its series, queries to the shards, the shards evaluated the function ---"
paste <(printf '%s\n' "${cases[@]}") <(echo "$equal") <(echo "$shards")

$CLICKHOUSE_CLIENT -q "
    DROP TABLE ts_by_series;
    DROP TABLE ts_by_tag;
    DROP TABLE ts_split;
    DROP TABLE ts_by_tags;
    DROP TABLE ts_all;
    DROP DATABASE shard_0;
    DROP DATABASE shard_1;
"
