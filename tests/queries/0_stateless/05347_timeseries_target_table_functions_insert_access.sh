#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

# Writing through a target table function of a TimeSeries table needs INSERT on that table and on the target,
# like `INSERT INTO` the TimeSeries table, and does not need SELECT.
# Reading through it needs SELECT on that table, which covers an inner target, and SELECT on the whole of an external target.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=none

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
db="${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1 -q "
    DROP USER IF EXISTS ${user};
    CREATE USER ${user};
    CREATE TABLE ${db}.ts ENGINE = TimeSeries SETTINGS version = 12;
    GRANT SELECT ON ${db}.ts TO ${user};
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${user};
"

phase=0
function try_inserts()
{
    phase=$((phase + 1))
    echo "-- with ${1}:"
    for insert in \
        "timeSeriesSamples(${db}.ts) (id, bucket, samples) VALUES ((${phase}, '00000000-0000-0000-0000-000000000001'), 0, [(${phase}, 1)])" \
        "timeSeriesTags(${db}.ts) (metric_name, tags) VALUES ('m${phase}', {'job': 'api'})" \
        "timeSeriesTimeRanges(${db}.ts) (id, min_time, max_time) VALUES ((${phase}, '00000000-0000-0000-0000-000000000001'), 1000, 2000)" \
        "timeSeriesMetricFamilies(${db}.ts) (metric_family, type) VALUES ('m${phase}', 'gauge')"
    do
        error=$(${CLICKHOUSE_CLIENT} --user "${user}" --async_insert 0 -q "INSERT INTO FUNCTION ${insert}" 2>&1 \
            | grep -m1 -oE "grant (SELECT|INSERT) ON ${db}\.(ts|\`[^\`]*\`)|\([A-Z_]+\)" \
            | sed -E "s/${db}/db/; s/\`\.inner_id\.([a-z]+)\.[^\`]*\`/<\1 target>/" | paste -sd ' ' -)
        echo "${insert%%(*}: ${error:-OK}"
    done
    ${CLICKHOUSE_CLIENT} -q "
        SELECT (SELECT count() FROM timeSeriesSamples(${db}.ts)), (SELECT count() FROM timeSeriesTags(${db}.ts)),
               (SELECT count() FROM timeSeriesTimeRanges(${db}.ts)), (SELECT count() FROM timeSeriesMetricFamilies(${db}.ts))
    "
}

try_inserts "SELECT"

${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON ${db}.ts TO ${user}"
try_inserts "SELECT, INSERT on the TimeSeries table"

${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON ${db}.* TO ${user}"
try_inserts "SELECT, INSERT on the TimeSeries table and its targets"

${CLICKHOUSE_CLIENT} -q "REVOKE SELECT ON ${db}.ts FROM ${user}"
try_inserts "INSERT on the TimeSeries table and its targets"

function try_read()
{
    error=$(${CLICKHOUSE_CLIENT} --user "${user}" -q "${2}" 2>&1 \
        | grep -m1 -oE "grant (SELECT|SHOW COLUMNS) ON ${db}\.(\`[^\`]*\`|[a-z_]+)|\([A-Z_]+\)" \
        | sed -E "s/${db}/db/; s/\`\.inner_id\.([a-z]+)\.[^\`]*\`/<\1 target>/" | paste -sd ' ' -)
    echo "${1}: ${error:-OK}"
}

echo "-- reading needs SELECT on the TimeSeries table, which covers an inner target:"
try_read "without SELECT on the TimeSeries table" "SELECT count() FROM timeSeriesTags(${db}.ts)"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.ts TO ${user}"
try_read "inner target without SELECT" "SELECT count() FROM timeSeriesTags(${db}.ts)"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.* TO ${user}"
try_read "inner target with SELECT" "SELECT count() FROM timeSeriesTags(${db}.ts)"

# An external target needs its own grant, so a grant on the TimeSeries table does not open the columns of the target.
${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1 -q "
    REVOKE ALL ON ${db}.* FROM ${user};
    CREATE TABLE ${db}.ext_tags (id UInt64, metric_name LowCardinality(String), tags Map(LowCardinality(String), String))
    ENGINE = ReplacingMergeTree ORDER BY (metric_name, id);
    CREATE TABLE ${db}.ts_ext ENGINE = TimeSeries SETTINGS version = 9 TAGS ${db}.ext_tags;
    GRANT SELECT ON ${db}.ts_ext TO ${user};
"
try_read "external target without grants" "SELECT count() FROM timeSeriesTags(${db}.ts_ext)"
try_read "external target without grants, DESCRIBE" "DESCRIBE timeSeriesTags(${db}.ts_ext)"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT(id, metric_name) ON ${db}.ext_tags TO ${user}"
try_read "external target with SELECT on other columns" "SELECT tags FROM timeSeriesTags(${db}.ts_ext)"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.ext_tags TO ${user}"
try_read "external target with SELECT" "SELECT tags FROM timeSeriesTags(${db}.ts_ext)"
try_read "external target with SELECT, DESCRIBE" "DESCRIBE timeSeriesTags(${db}.ts_ext)"

# The selector and the PromQL table functions need SHOW COLUMNS on the TimeSeries table to be described, as `DESCRIBE TABLE`
# of that table does, and SELECT on it to be read, even with SELECT on its targets.
select_args="${db}.ts, 'm', min_time = 0, max_time = 1, return_columns = 'samples'"
${CLICKHOUSE_CLIENT} -q "
    REVOKE ALL ON ${db}.* FROM ${user};
    GRANT SELECT ON ${db}.ts_ext TO ${user};
"
for target in $(${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.tables WHERE database = '${db}' AND name LIKE '.inner_id.%'"); do
    ${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.\`${target}\` TO ${user}"
done
echo "-- the selector and the PromQL table functions need SHOW COLUMNS on the TimeSeries table to be described and SELECT to be read:"
try_read "timeSeriesSelector with SELECT on the targets only" "DESCRIBE timeSeriesSelector(${select_args})"
try_read "prometheusQuery with SELECT on the targets only" "DESCRIBE prometheusQuery(${db}.ts, 'm', 0)"
try_read "prometheusQueryRange with SELECT on the targets only" "DESCRIBE prometheusQueryRange(${db}.ts, 'm', 0, 1, 1)"
try_read "timeSeriesSelector with SELECT on the targets only, reading" "SELECT count() FROM timeSeriesSelector(${select_args})"
${CLICKHOUSE_CLIENT} -q "GRANT SHOW COLUMNS ON ${db}.ts TO ${user}"
try_read "timeSeriesSelector with SHOW COLUMNS" "DESCRIBE timeSeriesSelector(${select_args}) FORMAT Null"
try_read "timeSeriesSelector with SHOW COLUMNS, reading" "SELECT count() FROM timeSeriesSelector(${select_args})"
try_read "prometheusQuery with SHOW COLUMNS" "DESCRIBE prometheusQuery(${db}.ts, 'm', 0) FORMAT Null"
try_read "prometheusQuery with SHOW COLUMNS, reading" "SELECT count() FROM prometheusQuery(${db}.ts, 'm', 0)"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.ts TO ${user}"
try_read "timeSeriesSelector with SELECT" "SELECT count() FROM timeSeriesSelector(${select_args})"
try_read "prometheusQuery with SELECT" "DESCRIBE prometheusQuery(${db}.ts, 'm', 0)"
try_read "prometheusQueryRange with SELECT" "DESCRIBE prometheusQueryRange(${db}.ts, 'm', 0, 1, 1)"

# The selector and the PromQL reads apply the source table's row policy, like a plain SELECT from it does.
echo "-- the source table's row policy hides the series from the selector and the PromQL reads:"
policy_selector='{job=~"pol"}'
${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1 -q "
    CREATE TABLE ${db}.ts_policy ENGINE = TimeSeries;
    INSERT INTO ${db}.ts_policy (metric_name, tags, samples) VALUES
        ('visible_policy', {'job': 'pol'}, [(toDateTime64(100, 3), 1)]),
        ('hidden_policy', {'job': 'pol'}, [(toDateTime64(100, 3), 2)]);
    CREATE ROW POLICY hide_policy ON ${db}.ts_policy USING metric_name != 'hidden_policy' TO ${user};
    CREATE ROW POLICY admin_policy ON ${db}.ts_policy USING 1 TO CURRENT_USER;
    GRANT SELECT ON ${db}.ts_policy TO ${user};
"
# A plain SELECT from a TimeSeries table reads its inner tables with the rights of the user.
for target in $(${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.tables WHERE database = '${db}' AND name LIKE '.inner_id.%'"); do
    ${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.\`${target}\` TO ${user}"
done
echo "admin sees: $(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM ${db}.ts_policy")"
function read_count()
{
    echo "${1}: $(${CLICKHOUSE_CLIENT} --user "${user}" -q "${2}" 2>&1 | head -1)"
}
read_count "plain SELECT" "SELECT count() FROM ${db}.ts_policy"
read_count "timeSeriesSelector" "SELECT count() FROM timeSeriesSelector(${db}.ts_policy, '${policy_selector}', min_time = 0, max_time = 200, return_columns = 'samples')"
read_count "prometheusQuery" "SELECT count() FROM prometheusQuery(${db}.ts_policy, '${policy_selector}', 200) SETTINGS enable_time_series_aggregate_functions = 1"

# A policy over `tags`, which includes the metric name, and over `samples`, which the tags table doesn't have.
function read_counts()
{
    read_count "${1}, plain SELECT" "SELECT count() FROM ${db}.ts_policy"
    read_count "${1}, timeSeriesSelector" "SELECT count() FROM timeSeriesSelector(${db}.ts_policy, '${policy_selector}', min_time = 0, max_time = 200, return_columns = 'samples')"
}
${CLICKHOUSE_CLIENT} -q "ALTER ROW POLICY hide_policy ON ${db}.ts_policy USING tags['job'] = 'pol' AND tags['__name__'] != 'hidden_policy'"
read_counts "policy on tags"
${CLICKHOUSE_CLIENT} -q "ALTER ROW POLICY hide_policy ON ${db}.ts_policy USING arrayExists(s -> s.2 = 1, samples)"
read_counts "policy on samples"
${CLICKHOUSE_CLIENT} -q "
    DROP ROW POLICY hide_policy ON ${db}.ts_policy;
    DROP ROW POLICY admin_policy ON ${db}.ts_policy;
    DROP TABLE ${db}.ts_policy;
"

# A policy over `samples` of a table storing one sample per row (before version 11): its samples table has no `samples`
# column, so the policy decides by the id alone instead of failing the read with an unknown column.
${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1 -q "
    CREATE TABLE ${db}.ts_legacy ENGINE = TimeSeries SETTINGS version = 9, recent_samples_ttl_seconds = 0;
    INSERT INTO ${db}.ts_legacy (metric_name, tags, samples) VALUES
        ('legacy', {'job': 'pol'}, [(toDateTime64(100, 3), 1)]),
        ('legacy_hidden', {'job': 'pol'}, [(toDateTime64(100, 3), 2)]);
    CREATE ROW POLICY hide_legacy ON ${db}.ts_legacy USING arrayExists(s -> s.2 = 1, samples) TO ${user};
    GRANT SELECT ON ${db}.ts_legacy TO ${user};
"
for target in $(${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.tables WHERE database = '${db}' AND name LIKE '.inner_id.%'"); do
    ${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.\`${target}\` TO ${user}"
done
read_count "policy on samples, one sample per row, plain SELECT" "SELECT count() FROM ${db}.ts_legacy"
read_count "policy on samples, one sample per row, timeSeriesSelector" "SELECT count() FROM timeSeriesSelector(${db}.ts_legacy, '${policy_selector}', min_time = 0, max_time = 200, return_columns = 'samples')"
${CLICKHOUSE_CLIENT} -q "
    DROP ROW POLICY hide_legacy ON ${db}.ts_legacy;
    DROP TABLE ${db}.ts_legacy;
"

# A policy over `samples` decides per bucket: the selector and the PromQL reads hide the buckets that don't satisfy it,
# like a plain SELECT does, instead of returning every bucket of a series with a satisfying one.
policy_buckets='{job=~"pol"}'
${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1 -q "
    CREATE TABLE ${db}.ts_buckets ENGINE = TimeSeries SETTINGS samples_bucket_step_seconds = 60;
    INSERT INTO ${db}.ts_buckets (metric_name, tags, samples) VALUES
        ('one_bucket', {'job': 'pol'}, [(toDateTime64(100, 3), 1)]),
        ('two_buckets', {'job': 'pol'}, [(toDateTime64(100, 3), 1), (toDateTime64(200, 3), 2)]);
    CREATE ROW POLICY hide_buckets ON ${db}.ts_buckets USING tags['job'] = 'pol' AND arrayExists(s -> s.2 = 1, samples) TO ${user};
    CREATE ROW POLICY admin_buckets ON ${db}.ts_buckets USING 1 TO CURRENT_USER;
    GRANT SELECT ON ${db}.ts_buckets TO ${user};
"
for target in $(${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.tables WHERE database = '${db}' AND name LIKE '.inner_id.%'"); do
    ${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.\`${target}\` TO ${user}"
done
read_count "plain SELECT, satisfying buckets" "SELECT countIf(arrayExists(s -> s.2 = 1, samples)) FROM ${db}.ts_buckets"
read_count "plain SELECT, hidden buckets" "SELECT countIf(arrayExists(s -> s.2 = 2, samples)) FROM ${db}.ts_buckets"
read_count "timeSeriesSelector, satisfying buckets" "SELECT countIf(arrayExists(s -> s.2 = 1, samples)) FROM timeSeriesSelector(${db}.ts_buckets, '${policy_buckets}', min_time = 0, max_time = 300, return_columns = 'samples')"
read_count "timeSeriesSelector, hidden buckets" "SELECT countIf(arrayExists(s -> s.2 = 2, samples)) FROM timeSeriesSelector(${db}.ts_buckets, '${policy_buckets}', min_time = 0, max_time = 300, return_columns = 'samples')"
read_count "prometheusQuery, hidden values" "SELECT countIf(value = 2) FROM prometheusQuery(${db}.ts_buckets, '${policy_buckets}', 300) SETTINGS enable_time_series_aggregate_functions = 1"
read_count "prometheusQuery, visible values" "SELECT countIf(value = 1) FROM prometheusQuery(${db}.ts_buckets, '${policy_buckets}', 300) SETTINGS enable_time_series_aggregate_functions = 1"
${CLICKHOUSE_CLIENT} -q "
    DROP ROW POLICY hide_buckets ON ${db}.ts_buckets;
    DROP ROW POLICY admin_buckets ON ${db}.ts_buckets;
    DROP TABLE ${db}.ts_buckets;
"

# A policy mixing `metric_name` and `samples` with `OR` decides per bucket: the visible bucket must not authorize the hidden one.
${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1 -q "
    CREATE TABLE ${db}.ts_mixed ENGINE = TimeSeries SETTINGS version = 16, recent_samples_ttl_seconds = 0;
    INSERT INTO ${db}.ts_mixed (metric_name, tags, samples) VALUES
        ('m', {'job': 'api'}, [(toDateTime64(100, 3), 1.), (toDateTime64(3700, 3), 2.)]);
    CREATE ROW POLICY hide_mixed ON ${db}.ts_mixed USING metric_name = 'other' OR arrayExists(s -> s.2 = 1, samples) TO ${user};
    CREATE ROW POLICY admin_mixed ON ${db}.ts_mixed USING 1 TO CURRENT_USER;
    GRANT SELECT ON ${db}.ts_mixed TO ${user};
"
for target in $(${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.tables WHERE database = '${db}' AND name LIKE '.inner_id.%'"); do
    ${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.\`${target}\` TO ${user}"
done
read_count "mixed policy, plain SELECT" "SELECT arrayJoin(samples).2 FROM ${db}.ts_mixed"
read_count "mixed policy, timeSeriesSelector, hidden bucket range" "SELECT count() FROM timeSeriesSelector(${db}.ts_mixed, 'm', min_time = 3600, max_time = 3800, return_columns = 'samples')"
read_count "mixed policy, timeSeriesSelector, hidden values" "SELECT countIf(arrayExists(s -> s.2 = 2, samples)) FROM timeSeriesSelector(${db}.ts_mixed, 'm', min_time = 0, max_time = 4000, return_columns = 'samples')"
read_count "mixed policy, timeSeriesSelector, visible values" "SELECT countIf(arrayExists(s -> s.2 = 1, samples)) FROM timeSeriesSelector(${db}.ts_mixed, 'm', min_time = 0, max_time = 4000, return_columns = 'samples')"
read_count "mixed policy, prometheusQuery, hidden value" "SELECT countIf(value = 2) FROM prometheusQuery(${db}.ts_mixed, 'm', 4000) SETTINGS enable_time_series_aggregate_functions = 1"
${CLICKHOUSE_CLIENT} -q "
    DROP ROW POLICY hide_mixed ON ${db}.ts_mixed;
    DROP ROW POLICY admin_mixed ON ${db}.ts_mixed;
    DROP TABLE ${db}.ts_mixed;
"

echo "-- a policy over the tags of a tag with its own column:"
${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1 -q "
    CREATE TABLE ${db}.ts_policy ENGINE = TimeSeries SETTINGS tags_to_columns = {'job': 'job'};
    INSERT INTO ${db}.ts_policy (metric_name, tags, samples) VALUES
        ('visible_policy', {'job': 'pol'}, [(toDateTime64(100, 3), 1)]),
        ('hidden_policy', {'job': 'pol_hidden'}, [(toDateTime64(100, 3), 2)]);
    CREATE ROW POLICY hide_policy ON ${db}.ts_policy USING tags['job'] = 'pol' TO ${user};
    GRANT SELECT ON ${db}.ts_policy TO ${user};
"
for target in $(${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.tables WHERE database = '${db}' AND name LIKE '.inner_id.%'"); do
    ${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.\`${target}\` TO ${user}"
done
policy_selector='{job=~"pol.*"}'
read_counts "tags_to_columns"
${CLICKHOUSE_CLIENT} -q "
    DROP ROW POLICY hide_policy ON ${db}.ts_policy;
    DROP TABLE ${db}.ts_policy;
"

${CLICKHOUSE_CLIENT} -q "
    DROP TABLE ${db}.ts;
    DROP TABLE ${db}.ts_ext;
    DROP TABLE ${db}.ext_tags;
    DROP USER ${user};
"
