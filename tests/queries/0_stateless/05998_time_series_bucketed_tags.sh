#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
# Tag no-replicated-database: the test prints `engine_full` of the inner tags table, which is a replicated engine there.
# Disable force_primary_key_reverse_order: `engine_full` of the inner tags table prints the sorting key direction.

# A table of version 13 stores a row of a time series in the tags table for each time bucket with float or histogram samples
# of the series, and has no time ranges table. The inner tags table is partitioned by month and ordered by `(bucket, metric_name, id)`.
# Queries return the same results as for a table of version 12.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="$CLICKHOUSE_CLIENT --allow_experimental_time_series_table 1 --session_timezone UTC --force_primary_key_reverse_order 0"

function inner_table()
{
    $CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase()
        AND name = concat('.inner_id.$2.', (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = '$1'))"
}

$CLIENT -nm -q "
CREATE TABLE ts_v12 ENGINE = TimeSeries SETTINGS version = 12, recent_samples_ttl_seconds = 0;
CREATE TABLE ts_1d ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
CREATE TABLE ts_6h ENGINE = TimeSeries SETTINGS tags_bucket_step_seconds = 21600, recent_samples_ttl_seconds = 0;
CREATE TABLE ts_no_cache ENGINE = TimeSeries SETTINGS tags_deduplication_cache_size_bytes = 0, recent_samples_ttl_seconds = 0;
CREATE TABLE ts_months ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
CREATE TABLE ts_days ENGINE = TimeSeries
    SETTINGS tags_partition_by = 'toYYYYMMDD(toDateTime(bucket, \'UTC\'))', tags_bucket_step_seconds = 345600, recent_samples_ttl_seconds = 0
    TAGS INNER ENGINE = ReplacingMergeTree PARTITION BY toYear(toDateTime(bucket, 'UTC'));
"

# The rows of the tags table without the deduplication cache are counted before a merge.
$CLIENT -q "SYSTEM STOP MERGES \`$(inner_table ts_no_cache tags)\`"

echo '-- definition of the tags table'
tags_table=$(inner_table ts_1d tags)
$CLIENT -nm -q "
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = '$tags_table' ORDER BY position;
SELECT engine_full FROM system.tables WHERE database = currentDatabase() AND name = '$tags_table';
SELECT name, extract(create_table_query, 'version = [0-9]+'), extract(create_table_query, 'tags_bucket_step_seconds = [0-9]+'),
    position(create_table_query, '\`histograms\`') > 0
FROM system.tables WHERE database = currentDatabase() AND name IN ('ts_1d', 'ts_6h') ORDER BY name;
"

echo '-- definition of the tags table with the setting tags_partition_by: it overrides the partition key of the engine declaration'
$CLIENT -q "SELECT engine_full FROM system.tables WHERE database = currentDatabase() AND name = '$(inner_table ts_days tags)'"

echo '-- time ranges tables: version 12, version 13'
inner_table ts_v12 timeranges | wc -l
inner_table ts_1d timeranges | wc -l

echo '-- rejected: the time ranges table, the settings of the buckets of the tags table for an earlier version, a zero step'
$CLIENT -q "CREATE TABLE ts_rejected ENGINE = TimeSeries SETTINGS store_time_ranges = 1" 2>&1 | grep -o -m1 'INVALID_SETTING_VALUE'
$CLIENT -q "CREATE TABLE ts_rejected ENGINE = TimeSeries TIME RANGES INNER ENGINE = AggregatingMergeTree" 2>&1 | grep -o -m1 'INCORRECT_QUERY'
$CLIENT -q "CREATE TABLE ts_rejected ENGINE = TimeSeries SETTINGS version = 12, tags_bucket_step_seconds = 86400" 2>&1 | grep -o -m1 'INVALID_SETTING_VALUE'
$CLIENT -q "CREATE TABLE ts_rejected ENGINE = TimeSeries SETTINGS version = 12, tags_partition_by = 'toYYYYMM(bucket)'" 2>&1 | grep -o -m1 'INVALID_SETTING_VALUE'
$CLIENT -q "CREATE TABLE ts_rejected ENGINE = TimeSeries SETTINGS tags_bucket_step_seconds = 0" 2>&1 | grep -o -m1 'INVALID_SETTING_VALUE'

# The buckets of one day start at 0, 86400, and 345600. The buckets of six hours start at 0, 86400, and 388800.
inserts=""
for table in ts_v12 ts_1d ts_6h ts_no_cache; do
    inserts+="
    INSERT INTO $table (metric_name, tags, samples) VALUES
        ('cpu', map('job', 'a', 'instance', '1'), [(toDateTime64(1000, 3), 1.), (toDateTime64(87400, 3), 2.)]),
        ('cpu', map('job', 'a', 'instance', '2'), [(toDateTime64(1000, 3), 10.)]),
        ('cpu', map('job', 'b', 'instance', '3'), [(toDateTime64(87400, 3), 100.)]),
        ('mem', map('job', 'a'), [(toDateTime64(1000, 3), 5.), (toDateTime64(87400, 3), 6.)]);
    INSERT INTO $table (metric_name, tags, samples) VALUES
        ('cpu', map('job', 'a', 'instance', '1'), [(toDateTime64(87460, 3), 3.)]),
        ('cpu', map('job', 'b', 'instance', '3'), [(toDateTime64(87460, 3), 200.), (toDateTime64(400000, 3), 300.)]);
    INSERT INTO $table (metric_name, tags, histograms)
    SELECT 'hist_only', map('job', 'h', 'instance', '1'),
        CAST([(toDateTime64(1000, 3), 5, 2.5, [(0, 3), (1, 2)]), (toDateTime64(87400, 3), 8, 4.0, [(0, 5), (1, 3)])],
             'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(index Int32, count Int64))))');
    INSERT INTO $table (metric_name, tags, samples, histograms)
    SELECT 'mixed_hist', map('job', 'h', 'instance', '2'), [(toDateTime64(1000, 3), 7.)],
        CAST([(toDateTime64(400000, 3), 11, 6.0, [(0, 11)])],
             'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(index Int32, count Int64))))');
    "
done
$CLIENT -nm -q "$inserts"

echo '-- rows of the tags table: one row per time series and bucket of one day'
$CLIENT -q "SELECT metric_name, tags['instance'], toUnixTimestamp(bucket), count() FROM timeSeriesTags(ts_1d) GROUP BY ALL ORDER BY ALL"
echo '-- rows of the tags table: one row per time series and bucket of six hours'
$CLIENT -q "SELECT metric_name, tags['instance'], toUnixTimestamp(bucket), count() FROM timeSeriesTags(ts_6h) GROUP BY ALL ORDER BY ALL"

echo '-- partitions of the tags table: the buckets of one month, the buckets of two months'
$CLIENT -nm -q "
INSERT INTO ts_months (metric_name, tags, samples) VALUES
    ('cpu', map('job', 'a'), [(toDateTime64(1000, 3), 1.), (toDateTime64(2700000, 3), 2.)]);
SELECT DISTINCT partition FROM system.parts WHERE database = currentDatabase() AND table = '$(inner_table ts_1d tags)' AND active ORDER BY partition;
SELECT toUnixTimestamp(bucket) FROM timeSeriesTags(ts_months) ORDER BY ALL;
SELECT DISTINCT partition FROM system.parts WHERE database = currentDatabase() AND table = '$(inner_table ts_months tags)' AND active ORDER BY partition;
"

echo '-- partitions of the tags table with the setting tags_partition_by: buckets of four days, one partition per day'
$CLIENT -nm -q "
INSERT INTO ts_days (metric_name, tags, samples) VALUES
    ('cpu', map('job', 'a'), [(toDateTime64(1000, 3), 1.), (toDateTime64(87400, 3), 2.), (toDateTime64(400000, 3), 3.)]);
SELECT toUnixTimestamp(bucket) FROM timeSeriesTags(ts_days) ORDER BY ALL;
SELECT DISTINCT partition FROM system.parts WHERE database = currentDatabase() AND table = '$(inner_table ts_days tags)' AND active ORDER BY partition;
SELECT tags, value FROM prometheusQuery(ts_days, 'cpu', 400010) ORDER BY ALL;
"

function compare_all()
{
    python3 - "$CLIENT" <<'PY'
import subprocess
import sys

client = sys.argv[1]
cases = [
    ("-- instant query in the first bucket",
     "SELECT tags, value FROM prometheusQuery(TABLE, 'cpu', 1010) ORDER BY ALL"),
    ("-- instant query in the second bucket",
     "SELECT tags, value FROM prometheusQuery(TABLE, 'cpu', 87470) ORDER BY ALL"),
    ("-- instant query in the last bucket",
     "SELECT tags, value FROM prometheusQuery(TABLE, '{__name__=~\"cpu|mem\"}', 400010) ORDER BY ALL"),
    ("-- aggregation in the second bucket",
     "SELECT tags, value FROM prometheusQuery(TABLE, 'sum by (job) (cpu)', 87470) ORDER BY ALL"),
    ("-- matchers",
     "SELECT tags, value FROM prometheusQuery(TABLE, 'cpu{instance=~\"1|3\", job!=\"b\"}', 87470) ORDER BY ALL"),
    ("-- window over two buckets",
     "SELECT tags, value FROM prometheusQuery(TABLE, 'max_over_time(cpu[2d])', 87470) ORDER BY ALL"),
    ("-- window over two buckets by job",
     "SELECT tags, value FROM prometheusQuery(TABLE, 'count_over_time({job=\"a\"}[2d])', 87470) ORDER BY ALL"),
    ("-- window over all buckets",
     "SELECT tags, value FROM prometheusQuery(TABLE, 'count_over_time({job=~\"a|b\"}[5d])', 400010) ORDER BY ALL"),
    ("-- range query over two buckets",
     "SELECT tags, samples FROM prometheusQueryRange(TABLE, 'count by (job) (cpu)', 1000, 87400, 43200) ORDER BY ALL"),
    ("-- window without samples",
     "SELECT count() FROM prometheusQuery(TABLE, 'cpu', 500000)"),
    ("-- selector for float samples",
     "SELECT count(), sum(length(samples)) FROM timeSeriesSelector(TABLE, 'cpu', 80000, 90000, 'samples')"),
    ("-- selector for histogram-only series across buckets",
     "SELECT arrayMap(h -> (h.timestamp, h.count_int, h.sum), histograms) FROM timeSeriesSelector(TABLE, 'hist_only', 0, 100000, 'histograms') ORDER BY ALL"),
    ("-- selector for histogram-only series in second bucket",
     "SELECT arrayMap(h -> (h.timestamp, h.count_int), histograms) FROM timeSeriesSelector(TABLE, 'hist_only', 86400, 90000, 'histograms') ORDER BY ALL"),
    ("-- selector for mixed series across buckets",
     "SELECT samples, arrayMap(h -> (h.timestamp, h.count_int), histograms) FROM timeSeriesSelector(TABLE, 'mixed_hist', 0, 450000, 'samples_and_histograms') ORDER BY ALL"),
    ("-- selector for mixed series in histogram-only bucket",
     "SELECT samples, arrayMap(h -> (h.timestamp, h.count_int), histograms) FROM timeSeriesSelector(TABLE, 'mixed_hist', 350000, 450000, 'samples_and_histograms') ORDER BY ALL"),
    ("-- read of the table",
     "SELECT metric_name, tags, samples, arrayMap(h -> (h.timestamp, h.count_int, h.sum), histograms) FROM TABLE ORDER BY ALL"),
    ("-- read of the tags of the table: a time series is returned once",
     "SELECT metric_name, tags FROM TABLE ORDER BY ALL"),
]
tables = ["ts_v12", "ts_1d", "ts_6h", "ts_no_cache"]
sql_parts = []
for idx, (_, q) in enumerate(cases):
    for t in tables:
        sql_parts.append(f"SELECT '__MARK_{idx}_{t}__';")
        sql_parts.append(q.replace("TABLE", t) + ";")

out = subprocess.check_output(f"{client} -nm", input="\n".join(sql_parts), text=True, shell=True)
sections = {}
cur = None
for line in out.splitlines():
    if line.startswith("__MARK_") and line.endswith("__"):
        cur = line[7:-2]
        sections[cur] = []
    elif cur is not None:
        sections[cur].append(line)

for idx, (title, _) in enumerate(cases):
    print(title)
    base = "\n".join(sections[f"{idx}_ts_v12"])
    if base:
        print(base)
    for t in tables[1:]:
        got = "\n".join(sections[f"{idx}_{t}"])
        if got == base:
            print(f"{t}: equal to version 12")
        else:
            print(f"{t}: DIFFERENT from version 12: {got}")
PY
}

compare_all

echo '-- rows of a time series in one bucket: without the deduplication cache, with it'
$CLIENT -nm -q "
SELECT metric_name, tags['instance'], toUnixTimestamp(bucket), count() FROM timeSeriesTags(ts_no_cache) WHERE bucket = 86400 GROUP BY ALL ORDER BY ALL;
SELECT metric_name, tags['instance'], toUnixTimestamp(bucket), count() FROM timeSeriesTags(ts_1d) WHERE bucket = 86400 GROUP BY ALL ORDER BY ALL;
"

echo '-- after a merge: one row per time series and bucket'
$CLIENT -nm -q "
SYSTEM START MERGES \`$(inner_table ts_no_cache tags)\`;
OPTIMIZE TABLE \`$(inner_table ts_no_cache tags)\` FINAL;
SELECT metric_name, tags['instance'], toUnixTimestamp(bucket), count() FROM timeSeriesTags(ts_no_cache) GROUP BY ALL ORDER BY ALL;
"

echo '-- the same queries after the merge'
after_merge=$(compare_all)
grep -c 'equal to version 12' <<< "$after_merge"
grep -c 'DIFFERENT' <<< "$after_merge" || true

$CLIENT -nm -q "
DROP TABLE ts_v12;
DROP TABLE ts_1d;
DROP TABLE ts_6h;
DROP TABLE ts_no_cache;
DROP TABLE ts_months;
DROP TABLE ts_days;
"
