#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The rows that the plan of a scalar reads use the read quota of the `RUN PLAN` query, as the rows of a scalar
# subquery use the quota of its query. A quota `KEYED BY normalized_query_hash` has counters for each query pattern,
# so the plan of the scalar must count its rows for the pattern of the query that it is a part of.
# Users and quotas are global for the server, so their names have the name of the test database.

user="u_06426_${CLICKHOUSE_DATABASE}"
quota="q_06426_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${user}"
${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${quota}"
${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_scalar_quota"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_scalar_quota (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "INSERT INTO t_scalar_quota SELECT number FROM numbers(6)"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${user}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_scalar_quota TO ${user}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${quota} KEYED BY normalized_query_hash FOR INTERVAL 100 YEAR MAX read_rows = 10 TO ${user}"

# The plan of the scalar reads the 6 rows of the table, and the plan of the result reads them again. The filter of
# the scalar makes the query read the rows too: without it the query would take the sum from the statistics of the part.
document="{\"version\": 1, \"result\": \"r\", \"nodes\": [
  {\"id\": \"odd\", \"op\": \"read\", \"table\": \"${CLICKHOUSE_DATABASE}.t_scalar_quota\", \"columns\": [\"x\"],
   \"filter\": \"x % 2 = 1\"},
  {\"id\": \"__plan_scalar_total\", \"op\": \"aggregate\", \"input\": \"odd\", \"aggregates\": [\"sum(x) AS s\"]},
  {\"id\": \"t\", \"op\": \"read\", \"table\": \"${CLICKHOUSE_DATABASE}.t_scalar_quota\", \"columns\": [\"x\"]},
  {\"id\": \"p\", \"op\": \"project\", \"input\": \"t\", \"columns\": [\"x + __plan_scalar_total AS y\"], \"scalars\": [\"__plan_scalar_total\"]},
  {\"id\": \"r\", \"op\": \"aggregate\", \"input\": \"p\", \"aggregates\": [\"sum(y) AS result\"]}]}"
# No parallel replicas for the queries of the quota user: each replica that reads uses the quota for its own query.
run_plan="RUN PLAN '${document}' SETTINGS allow_experimental_query_plan_document = 1, enable_parallel_replicas = 0"
select="SELECT sum(x + (SELECT sum(x) FROM t_scalar_quota WHERE x % 2 = 1)) FROM t_scalar_quota SETTINGS enable_parallel_replicas = 0"

echo "-- without the quota user the document and the query return one value"
${CLICKHOUSE_CLIENT} -q "${run_plan}"
${CLICKHOUSE_CLIENT} -q "${select}"

# Only the line of the client with the error code: the server log lines that come to the client can have other codes.
# shellcheck disable=SC2086  # CLICKHOUSE_CLIENT must be word-split.
quota_error() { ${CLICKHOUSE_CLIENT} --user "${user}" --send_logs_level=none -q "$1" 2>&1 | grep -m1 -o '^Code: 201\.' || echo 'no error'; }

echo "-- the 12 rows of the scalar and of the result are more than the 10 rows of the quota"
echo "RUN PLAN: $(quota_error "${run_plan}")"
echo "SELECT: $(quota_error "${select}")"

${CLICKHOUSE_CLIENT} -q "DROP QUOTA ${quota}"
${CLICKHOUSE_CLIENT} -q "DROP USER ${user}"
${CLICKHOUSE_CLIENT} -q "DROP TABLE t_scalar_quota"
