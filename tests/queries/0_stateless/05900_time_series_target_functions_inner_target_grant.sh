#!/usr/bin/env bash

# A read through timeSeriesSamples, timeSeriesTags, timeSeriesTimeRanges or timeSeriesMetricFamilies needs SELECT on the
# TimeSeries table, which covers an inner target. A row policy or an additional_table_filters entry for the TimeSeries table
# is not applied to the target, so under one an inner target needs its own SELECT too. DESCRIBE needs no grant on it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
db="${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --enable_time_series_table 1 -q "
    DROP USER IF EXISTS ${user};
    CREATE USER ${user} NOT IDENTIFIED;
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${user};
    CREATE TABLE ${db}.ts ENGINE = TimeSeries SETTINGS version = 12;
    INSERT INTO ${db}.ts (metric_name, tags, samples) VALUES ('visible', map('job', 'a'), [(toDateTime64(140, 3), 1)]), ('hidden', map('job', 'b'), [(toDateTime64(140, 3), 2)]);
    GRANT SELECT ON ${db}.ts TO ${user};
"

function run()
{
    local out
    out=$(${CLICKHOUSE_CLIENT} --user "${user}" "$@" 2>&1)
    if grep -q "Exception" <<< "${out}"
    then
        grep -m1 -oE "grant SELECT ON ${db}\.(\`[^\`]*\`|[a-z_]+)|\([A-Z_]+\)" <<< "${out}" \
            | sed -E "s/${db}/db/; s/\`\.inner_id\.([a-z]+)\.[^\`]*\`/<\1 target>/" | paste -sd ' ' -
    else
        echo "${out:-OK}"
    fi
}

function all()
{
    for f in timeSeriesSamples timeSeriesTags timeSeriesTimeRanges timeSeriesMetricFamilies; do
        echo "${f}: $(run "$@" -q "SELECT count() FROM ${f}(${db}.ts)")"
    done
}

echo '--- no restriction'
all

echo '--- a row policy on the TimeSeries table'
${CLICKHOUSE_CLIENT} -q "CREATE ROW POLICY hide_${db} ON ${db}.ts USING metric_name != 'hidden' TO ${user}"
all
echo "describe: $(run -q "DESCRIBE TABLE timeSeriesTags(${db}.ts) FORMAT Null")"
tags_target=$(${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.tables WHERE database = '${db}' AND name LIKE '.inner_id.tags.%'")
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.\`${tags_target}\` TO ${user}"
echo "tags with SELECT on its inner target: $(run -q "SELECT count() FROM timeSeriesTags(${db}.ts)")"
${CLICKHOUSE_CLIENT} -q "REVOKE SELECT ON ${db}.\`${tags_target}\` FROM ${user}"

echo '--- the row policy dropped'
${CLICKHOUSE_CLIENT} -q "DROP ROW POLICY hide_${db} ON ${db}.ts"
all

echo '--- additional_table_filters'
echo "restrictive: $(run --additional_table_filters "{'${db}.ts': '0'}" -q "SELECT count() FROM timeSeriesTags(${db}.ts)")"
echo "restrictive, short name: $(run --additional_table_filters "{'ts': 'metric_name != \'hidden\''}" -q "SELECT count() FROM timeSeriesSamples(${db}.ts)")"
echo "literal true: $(run --additional_table_filters "{'${db}.ts': '1'}" -q "SELECT count() FROM timeSeriesTags(${db}.ts)")"
echo "another table: $(run --additional_table_filters "{'${db}.other': '0'}" -q "SELECT count() FROM timeSeriesTags(${db}.ts)")"
echo "describe: $(run --additional_table_filters "{'${db}.ts': '0'}" -q "DESCRIBE TABLE timeSeriesTags(${db}.ts) FORMAT Null")"

${CLICKHOUSE_CLIENT} -q "DROP USER ${user}"
