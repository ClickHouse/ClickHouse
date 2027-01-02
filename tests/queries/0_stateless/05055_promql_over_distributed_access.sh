#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Without the SELECT grant nothing about the table may leak, not even via DESCRIBE or CREATE TABLE AS.

user="user_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --allow_experimental_time_series_table 1 --query "
DROP USER IF EXISTS ${user};
CREATE USER ${user} NOT IDENTIFIED;
GRANT CREATE TEMPORARY TABLE, CREATE TABLE ON *.* TO ${user};
CREATE TABLE ts_local ENGINE = TimeSeries;
CREATE TABLE ts_dist AS ts_local ENGINE = Distributed(test_shard_localhost, currentDatabase(), ts_local);
CREATE TABLE mt (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO ts_local (metric_name, tags, samples) VALUES ('m', map('job', 'a'), [(toDateTime64(140, 3), 1)]);
"

function run()
{
    local out
    if out=$(${CLICKHOUSE_CLIENT} --user "${user}" --allow_experimental_time_series_table 1 --query "$1" 2>&1); then echo 'OK'; else echo "${out}" | grep -o -m1 -E 'MergeTree|\([A-Z0-9_]+\)' | tr -d '()' | paste -sd ' ' -; fi
}

function all()
{
    echo "describe: $(run "DESCRIBE TABLE prometheusQuery(${CLICKHOUSE_DATABASE}.ts_dist, 'm', time = 140)")"
    echo "describe range: $(run "DESCRIBE TABLE prometheusQueryRange(${CLICKHOUSE_DATABASE}.ts_dist, 'm', start_time = 100, end_time = 140, step = 10)")"
    echo "create as: $(run "CREATE TABLE ${CLICKHOUSE_DATABASE}.stored AS prometheusQuery(${CLICKHOUSE_DATABASE}.ts_dist, 'm', time = 140)")"
    echo "select: $(run "SELECT count() FROM prometheusQuery(${CLICKHOUSE_DATABASE}.ts_dist, 'm', time = 140) FORMAT Null")"
    echo "other engine: $(run "DESCRIBE TABLE prometheusQuery(${CLICKHOUSE_DATABASE}.mt, 'm', time = 140)")"
    echo "describe local: $(run "DESCRIBE TABLE prometheusQuery(${CLICKHOUSE_DATABASE}.ts_local, 'm', time = 140)")"
    echo "describe range local: $(run "DESCRIBE TABLE prometheusQueryRange(${CLICKHOUSE_DATABASE}.ts_local, 'm', start_time = 100, end_time = 140, step = 10)")"
    echo "describe selector: $(run "DESCRIBE TABLE timeSeriesSelector(${CLICKHOUSE_DATABASE}.ts_local, 'm', min_time = 0, max_time = 140, return_columns = 'id_timestamp_value')")"
    echo "select selector: $(run "SELECT count() FROM timeSeriesSelector(${CLICKHOUSE_DATABASE}.ts_local, 'm', min_time = 0, max_time = 140, return_columns = 'id_timestamp_value') FORMAT Null")"
}

echo '--- no grants'
all

# SELECT implies SHOW COLUMNS, enough to describe the selector; its read queries the inner tables by name, so it needs their grants too.
echo '--- SELECT on the local TimeSeries table only'
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.ts_local TO ${user}"
all

# The shards are read remotely, so without READ ON REMOTE the Distributed table can't even be described.
echo '--- SELECT on all tables without READ ON REMOTE'
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${user}"
all

echo '--- with grants'
${CLICKHOUSE_CLIENT} --query "GRANT READ ON REMOTE TO ${user}"
all

${CLICKHOUSE_CLIENT} --query "DROP TABLE stored, ts_dist, ts_local, mt; DROP USER ${user}"
