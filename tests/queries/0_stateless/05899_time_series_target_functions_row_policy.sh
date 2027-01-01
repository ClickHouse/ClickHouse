#!/usr/bin/env bash

# The functions timeSeriesSamples, timeSeriesTags, timeSeriesTimeRanges and timeSeriesMetricFamilies read the target tables
# of a TimeSeries table, where a row policy or an additional_table_filters entry for the TimeSeries table is not applied,
# so a read under one is refused, as the selector does. DESCRIBE and INSERT show or write no rows of the table, so they work.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
db="${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1 -q "
    DROP USER IF EXISTS ${user};
    CREATE USER ${user} NOT IDENTIFIED;
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${user};
    -- Version 12 is the last one with a time ranges table, which timeSeriesTimeRanges returns.
    CREATE TABLE ${db}.ts ENGINE = TimeSeries SETTINGS version = 12;
    CREATE TABLE ${db}.mf (metric_family String, type String, unit String, help String) ENGINE = MergeTree ORDER BY metric_family;
    CREATE TABLE ${db}.ts_external ENGINE = TimeSeries SETTINGS version = 9 METRIC FAMILIES ${db}.mf;
    INSERT INTO ${db}.mf VALUES ('external', 'gauge', '', '');
    INSERT INTO ${db}.ts (metric_name, tags, samples) VALUES ('visible', map('job', 'a'), [(toDateTime64(140, 3), 1)]), ('hidden', map('job', 'b'), [(toDateTime64(140, 3), 2)]);
    GRANT SELECT ON ${db}.ts TO ${user};
    GRANT SELECT ON ${db}.ts_external TO ${user};
    GRANT SELECT ON ${db}.mf TO ${user};
"

function run()
{
    local out
    out=$(${CLICKHOUSE_CLIENT} --user "${user}" "$@" 2>&1)
    echo "${out}" | grep -o -m1 -E 'NOT_IMPLEMENTED|ACCESS_DENIED' || echo "${out:-OK}"
}

function all()
{
    for f in timeSeriesSamples timeSeriesData timeSeriesTags timeSeriesTimeRanges timeSeriesMetricFamilies timeSeriesMetrics; do
        echo "${f}: $(run "$@" -q "SELECT count() FROM ${f}(${db}.ts)")"
    done
    echo "tags: $(run "$@" -q "SELECT arraySort(groupArray(metric_name)) FROM timeSeriesTags(${db}.ts)")"
    echo "external target: $(run "$@" -q "SELECT count() FROM timeSeriesMetricFamilies(${db}.ts_external)")"
}

echo '--- no policy'
all

echo '--- a row policy on the TimeSeries table'
${CLICKHOUSE_CLIENT} -q "CREATE ROW POLICY hide_${db} ON ${db}.ts USING metric_name != 'hidden' TO ${user}"
${CLICKHOUSE_CLIENT} -q "CREATE ROW POLICY hide_${db} ON ${db}.ts_external USING 0 TO ${user}"
all
echo "describe: $(run -q "DESCRIBE TABLE timeSeriesTags(${db}.ts) FORMAT Null")"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON ${db}.ts TO ${user}"
echo "insert: $(run -q "INSERT INTO FUNCTION timeSeriesMetricFamilies(${db}.ts) (metric_family, type, help, unit) VALUES ('m', 'gauge', '', '')")"
${CLICKHOUSE_CLIENT} -q "REVOKE INSERT ON ${db}.ts FROM ${user}"

echo '--- the row policy dropped'
${CLICKHOUSE_CLIENT} -q "DROP ROW POLICY hide_${db} ON ${db}.ts"
${CLICKHOUSE_CLIENT} -q "DROP ROW POLICY hide_${db} ON ${db}.ts_external"
all

echo '--- additional_table_filters'
echo "restrictive: $(run --additional_table_filters "{'${db}.ts': '0'}" -q "SELECT count() FROM timeSeriesTags(${db}.ts)")"
echo "restrictive, short name: $(run --additional_table_filters "{'ts': 'metric_name != \'hidden\''}" -q "SELECT count() FROM timeSeriesSamples(${db}.ts)")"
echo "restrictive, case insensitive qualified: $(run --enable_case_insensitive_syntax=1 --additional_table_filters "{'${db^^}.TS': '0'}" -q "SELECT count() FROM timeSeriesTags(${db}.ts)")"
echo "restrictive, case insensitive short name: $(run --enable_case_insensitive_syntax=1 --additional_table_filters "{'TS': '0'}" -q "SELECT count() FROM timeSeriesSamples(${db}.ts)")"
echo "case sensitive uppercase: $(run --enable_case_insensitive_syntax=0 --additional_table_filters "{'${db^^}.TS': '0'}" -q "SELECT count() FROM timeSeriesTags(${db}.ts)")"
echo "literal true: $(run --additional_table_filters "{'${db}.ts': '1'}" -q "SELECT count() FROM timeSeriesTags(${db}.ts)")"
echo "another table: $(run --additional_table_filters "{'${db}.other': '0'}" -q "SELECT count() FROM timeSeriesTags(${db}.ts)")"
echo "describe: $(run --additional_table_filters "{'${db}.ts': '0'}" -q "DESCRIBE TABLE timeSeriesTags(${db}.ts) FORMAT Null")"

${CLICKHOUSE_CLIENT} -q "DROP TABLE ${db}.ts_external, ${db}.mf, ${db}.ts; DROP USER ${user}"
