#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `RUN PLAN` reads tables and returns rows as a `SELECT` does, so it uses the `query_selects` quota of the user.
# Users and quotas are global for the server, so their names have the name of the test database.

user="u_06347_${CLICKHOUSE_DATABASE}"
quota="q_06347_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${user}"
${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${quota}"
${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_doc_quota"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_doc_quota (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "INSERT INTO t_doc_quota VALUES (1)"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${user}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_doc_quota TO ${user}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${quota} FOR INTERVAL 100 YEAR MAX query_selects = 2 TO ${user}"

document="{\"version\": 1, \"result\": \"r\", \"nodes\": [{\"id\": \"r\", \"op\": \"read\", \"table\": \"${CLICKHOUSE_DATABASE}.t_doc_quota\", \"columns\": [\"x\"]}]}"
# No parallel replicas for the queries of the quota user: each replica that reads uses the quota for its own query.
select="SELECT x FROM t_doc_quota SETTINGS enable_parallel_replicas = 0"
run_plan="RUN PLAN '${document}' SETTINGS allow_experimental_query_plan_document = 1, enable_parallel_replicas = 0"

echo "-- a SELECT and a RUN PLAN use the quota"
${CLICKHOUSE_CLIENT} --user "${user}" -q "${select}"
${CLICKHOUSE_CLIENT} --user "${user}" -q "${run_plan}"

# Only the line of the client with the error code: the server log lines that come to the client can have other codes.
echo "-- the quota is used up"
${CLICKHOUSE_CLIENT} --user "${user}" --send_logs_level=none -q "${run_plan}" 2>&1 | grep -m1 -o '^Code: 201\.'
${CLICKHOUSE_CLIENT} --user "${user}" --send_logs_level=none -q "${select}" 2>&1 | grep -m1 -o '^Code: 201\.'

${CLICKHOUSE_CLIENT} -q "DROP QUOTA ${quota}"
${CLICKHOUSE_CLIENT} -q "DROP USER ${user}"
${CLICKHOUSE_CLIENT} -q "DROP TABLE t_doc_quota"
