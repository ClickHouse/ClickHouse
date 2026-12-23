#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

# A table created AS timeSeriesSelector keeps the parsed function, so every read checks the SELECT grant on the source again,
# even with the grants on the saved table and on the inner tables.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
db="${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1 -q "
    DROP USER IF EXISTS ${user};
    CREATE USER ${user} NOT IDENTIFIED;
    CREATE TABLE ${db}.ts ENGINE = TimeSeries;
    INSERT INTO ${db}.ts (metric_name, tags, samples) VALUES ('m', map('job', 'a'), [(toDateTime64(140, 3), 7)]);
    CREATE TABLE ${db}.saved AS timeSeriesSelector(${db}.ts, 'm', min_time = 0, max_time = 140, return_columns = 'timestamp_and_value');
    GRANT SELECT ON ${db}.saved TO ${user};
"
for target in $(${CLICKHOUSE_CLIENT} -q "SELECT name FROM system.tables WHERE database = '${db}' AND name LIKE '.inner%'"); do
    ${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.\`${target}\` TO ${user}"
done

function read_saved()
{
    local out
    out=$(${CLICKHOUSE_CLIENT} --user "${user}" -q "SELECT value FROM ${db}.saved" 2>&1)
    echo "${out}" | grep -o -m1 'ACCESS_DENIED' || echo "${out}"
}

echo '--- read by the creator'
${CLICKHOUSE_CLIENT} -q "SELECT value FROM ${db}.saved"

echo '--- no grant on the source'
read_saved

echo '--- SELECT on the source'
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.ts TO ${user}"
read_saved

echo '--- SELECT on the source revoked'
${CLICKHOUSE_CLIENT} -q "REVOKE SELECT ON ${db}.ts FROM ${user}"
read_saved

# The type of `id` comes from the tags target, so an external `Alias` one needs the grant on the table it points to too.
echo '--- an external Alias tags target'
${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1 -q "
    CREATE TABLE ${db}.tags_private (id UUID, metric_name LowCardinality(String), tags Map(LowCardinality(String), String))
        ENGINE = ReplacingMergeTree ORDER BY (metric_name, id);
    CREATE TABLE ${db}.tags_alias ENGINE = Alias('${db}', 'tags_private');
    CREATE TABLE ${db}.ts_alias ENGINE = TimeSeries SETTINGS version = 9 TAGS ${db}.tags_alias;
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${user};
    GRANT SHOW COLUMNS ON ${db}.ts_alias TO ${user};
    GRANT SHOW COLUMNS ON ${db}.tags_alias TO ${user};
"

function run()
{
    local out
    if out=$(${CLICKHOUSE_CLIENT} --user "${user}" -q "$1" 2>&1); then echo 'OK'; else echo "${out}" | grep -o -m1 -E '\([A-Z_]+\)' | tr -d '()'; fi
}

selector="timeSeriesSelector(${db}.ts_alias, 'm', min_time = 0, max_time = 140, return_columns = 'timestamp_and_value')"
echo "describe without the grant on the table the alias points to: $(run "DESCRIBE TABLE ${selector}")"
${CLICKHOUSE_CLIENT} -q "GRANT SHOW COLUMNS ON ${db}.tags_private TO ${user}"
echo "describe: $(run "DESCRIBE TABLE ${selector}")"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.* TO ${user}; REVOKE SELECT ON ${db}.tags_private FROM ${user}"
echo "select without SELECT on the table the alias points to: $(run "SELECT count() FROM ${selector}")"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${db}.tags_private TO ${user}"
echo "select: $(run "SELECT count() FROM ${selector}")"

${CLICKHOUSE_CLIENT} -q "DROP TABLE ${db}.saved, ${db}.ts_alias, ${db}.tags_alias, ${db}.tags_private, ${db}.ts; DROP USER ${user}"
