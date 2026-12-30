#!/usr/bin/env bash

# The functions timeSeriesSamples, timeSeriesTags, timeSeriesTimeRanges and timeSeriesMetricFamilies return a target table
# of a TimeSeries table, so they need the grant on the TimeSeries table: SHOW COLUMNS for the structure, SELECT to read, INSERT
# to write. An inner target needs nothing more, like the inner table of a materialized view, an external one needs the grant too,
# and an `Alias` one also on the table it points to. Nothing about the source, not even its engine or existence, is revealed
# without the grant.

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
    CREATE TABLE ${db}.mt (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO ${db}.ts (metric_name, tags, samples) VALUES ('m', map('job', 'a'), [(toDateTime64(140, 3), 1)]);
"

function run()
{
    local out
    if out=$(${CLICKHOUSE_CLIENT} --user "${user}" -q "$1" 2>&1); then echo 'OK'; else echo "${out}" | grep -o -m1 -E '\([A-Z0-9_]+\)' | tr -d '()'; fi
}

function all()
{
    for f in timeSeriesSamples timeSeriesData timeSeriesTags timeSeriesTimeRanges timeSeriesMetricFamilies timeSeriesMetrics; do
        echo "${f}: describe $(run "DESCRIBE TABLE ${f}(${db}.ts)"), select $(run "SELECT * FROM ${f}(${db}.ts) FORMAT Null")"
    done
    echo "insert: $(run "INSERT INTO FUNCTION timeSeriesMetricFamilies(${db}.ts) (metric_family, type, help, unit) VALUES ('injected', 'gauge', '', '')")"
    echo "other engine: $(run "DESCRIBE TABLE timeSeriesSamples(${db}.mt)")"
    echo "no table: $(run "DESCRIBE TABLE timeSeriesSamples(${db}.no_such_table)")"
}

echo '--- no grants'
all

echo '--- SELECT on the TimeSeries table only'
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.ts TO ${user}"
all

echo '--- SELECT on the target tables only'
${CLICKHOUSE_CLIENT} -q "REVOKE SELECT ON ${db}.ts FROM ${user}"
for target in $(${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.tables WHERE database = '${db}' AND name LIKE '.inner%'"); do
    ${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.\`${target}\` TO ${user}"
done
all

echo '--- SELECT on the database'
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.* TO ${user}"
all

echo '--- SELECT and INSERT on the database'
${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON ${db}.* TO ${user}"
all

echo '--- metric families'
${CLICKHOUSE_CLIENT} -q "SELECT metric_family FROM timeSeriesMetricFamilies(${db}.ts)"

echo '--- an external Alias target'
${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1 -q "
    REVOKE SELECT, INSERT ON ${db}.* FROM ${user};
    CREATE TABLE ${db}.mf_private (metric_family String, type String, unit String, help String DEFAULT 'confidential') ENGINE = MergeTree ORDER BY metric_family;
    CREATE TABLE ${db}.mf_alias ENGINE = Alias('${db}', 'mf_private');
    CREATE TABLE ${db}.ts_alias ENGINE = TimeSeries SETTINGS version = 9 METRIC FAMILIES ${db}.mf_alias;
    GRANT SHOW COLUMNS ON ${db}.ts_alias TO ${user};
"
echo "describe without the grant on the target: $(run "DESCRIBE TABLE timeSeriesMetricFamilies(${db}.ts_alias)")"
echo "describe an inner target: $(run "DESCRIBE TABLE timeSeriesSamples(${db}.ts_alias)")"
${CLICKHOUSE_CLIENT} -q "GRANT SHOW COLUMNS ON ${db}.mf_alias TO ${user}"
echo "describe: $(run "DESCRIBE TABLE timeSeriesMetricFamilies(${db}.ts_alias)")"
echo "describe metrics: $(run "DESCRIBE TABLE timeSeriesMetrics(${db}.ts_alias)")"
echo "describe alias: $(run "DESCRIBE TABLE ${db}.mf_alias")"
${CLICKHOUSE_CLIENT} -q "GRANT SHOW COLUMNS ON ${db}.mf_private TO ${user}"
echo "describe with the grant on the table the alias points to: $(run "DESCRIBE TABLE timeSeriesMetricFamilies(${db}.ts_alias)")"

${CLICKHOUSE_CLIENT} -q "DROP TABLE ${db}.ts_alias, ${db}.mf_alias, ${db}.mf_private, ${db}.ts, ${db}.mt; DROP USER ${user}"
