#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: `timeSeriesSelector` and `prometheusQuery` parse PromQL, which needs ANTLR4, disabled in the fast-test build.

# A table created AS `timeSeriesSelector`, `prometheusQuery` or `prometheusQueryRange` needs SELECT on the TimeSeries table
# on every read, so it stops reading once that grant is revoked, although the grants on the targets of the TimeSeries table remain.
# SHOW COLUMNS on the TimeSeries table, which is enough to describe `timeSeriesSelector`, is not enough to read it.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=none

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
db="${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -m -q "
    DROP USER IF EXISTS ${user};
    SET enable_time_series_table = 1;
    CREATE TABLE ${db}.ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
    INSERT INTO ${db}.ts (metric_name, tags, samples) VALUES ('m', {'job': 'api'}, [(toDateTime64(100, 3), 42.)]);
    CREATE USER ${user} NOT IDENTIFIED;
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${user};
    GRANT CREATE TABLE, SELECT ON ${db}.* TO ${user};
"

${CLICKHOUSE_CLIENT} --user "${user}" -m -q "
    CREATE TABLE ${db}.saved AS timeSeriesSelector(${db}.ts, 'm', min_time = 0, max_time = 200, return_columns = 'samples');
    CREATE TABLE ${db}.saved_q AS prometheusQuery(${db}.ts, 'm', 200);
    CREATE TABLE ${db}.saved_r AS prometheusQueryRange(${db}.ts, 'm', 100, 200, 10);
"

function try_reads()
{
    echo "-- ${1}:"
    for table in saved saved_q saved_r
    do
        output=$(${CLICKHOUSE_CLIENT} --user "${user}" --enable_time_series_aggregate_functions 1 -q "SELECT count() FROM ${db}.${table}" 2>&1 \
            | grep -m1 -oE "grant (SELECT|SHOW COLUMNS) ON ${db}\.[a-z_]+|\(ACCESS_DENIED\)|^[0-9]+$" \
            | sed -E "s/${db}/db/" | paste -sd ' ' -)
        echo "${table}: ${output}"
    done
}

try_reads "with SELECT on the TimeSeries table"
${CLICKHOUSE_CLIENT} -q "REVOKE SELECT ON ${db}.ts FROM ${user}"
try_reads "without SELECT on the TimeSeries table"
${CLICKHOUSE_CLIENT} -q "GRANT SHOW COLUMNS ON ${db}.ts TO ${user}"
try_reads "with SHOW COLUMNS on the TimeSeries table"

${CLICKHOUSE_CLIENT} -m -q "
    DROP TABLE ${db}.saved;
    DROP TABLE ${db}.saved_q;
    DROP TABLE ${db}.saved_r;
    DROP TABLE ${db}.ts;
    DROP USER ${user};
"
