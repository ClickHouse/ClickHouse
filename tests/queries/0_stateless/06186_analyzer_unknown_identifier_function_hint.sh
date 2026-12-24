#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Prints the part of the message between "Unknown" and "In scope": the hint must come before the query.
run()
{
    ${CLICKHOUSE_CLIENT} -q "$1" 2>&1 | grep -m1 -oE 'Unknown [a-z ]+ identifier `[^`]*`[^`]*\. In scope' \
        | sed -e 's/\. In scope$//' -e "s/${CLICKHOUSE_DATABASE}/default/g"
}

run "SELECT uptime"
run "SELECT UPTIME"
run "SELECT count FROM numbers(1)"
run "SELECT hostname"
run "SELECT HOSTNAME"
run "SELECT number FROM numbers(2) WHERE number IN uptime"
run "SELECT uptime FROM (SELECT 1 AS uptime_)"
run "SELECT uptim"

${CLICKHOUSE_CLIENT} -q "CREATE FUNCTION udf_141135_${CLICKHOUSE_DATABASE} AS x -> x + 1"
run "SELECT udf_141135_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} -q "DROP FUNCTION udf_141135_${CLICKHOUSE_DATABASE}"

# A key expression added by ALTER may use only the columns added by the same ALTER, so nothing else is suggested.
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_141135 (id UInt32) ENGINE = MergeTree ORDER BY id"
run "ALTER TABLE t_141135 MODIFY ORDER BY (id, uptime)"
${CLICKHOUSE_CLIENT} -q "DROP TABLE t_141135"
