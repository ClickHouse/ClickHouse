#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `RUN PLAN` checks the grants of the columns that a plan document reads and applies the row policies, as a `SELECT`
# query does. Users and policies are global for the server, so their names have the name of the test database.

user="u_06430_${CLICKHOUSE_DATABASE}"
policy="p_06430_${CLICKHOUSE_DATABASE}"
db="${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "
DROP USER IF EXISTS ${user};
CREATE TABLE t_access (x UInt64, secret String) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 1;
CREATE TABLE t_no_access (y UInt64) ENGINE = MergeTree ORDER BY y;
INSERT INTO t_access SELECT number, 's' || toString(number) FROM numbers(8);
INSERT INTO t_no_access SELECT number FROM numbers(3);
CREATE USER ${user};
GRANT SELECT(x) ON ${db}.t_access TO ${user};
CREATE ROW POLICY ${policy} ON ${db}.t_access FOR SELECT USING x >= 3 TO ${user};
"

function run_as_user()
{
    ${CLICKHOUSE_CLIENT} --user "${user}" --send_logs_level=none --allow_experimental_query_plan_document 1 \
        --enable_parallel_replicas 0 --automatic_parallel_replicas_mode 0 "${@:2}" -q "$1" 2>&1 | grep -v '^(query\|^Received exception' | grep -o '^Code: [0-9]*\.\|^[^C(].*'
}

# The parts of a plan for a cluster run on this server.
cluster=(--distributed_plan_execute_locally 1 --param__internal_cascades_cluster_node_count 4 --max_rows_to_group_by 0)

function read_node()
{
    echo "{\"id\": \"${4:-r}\", \"op\": \"read\", \"table\": \"${db}.$1\", \"columns\": [$2] $3}"
}
sort='{"id": "s", "op": "sort", "input": "r", "by": ["x"]}'
gather='{"id": "g", "op": "exchange", "kind": "gather", "input": "r"}'

echo "-- the rows that the policy allows: SQL, a document, a document for a cluster"
run_as_user "SELECT groupArray(x) FROM (SELECT x FROM ${db}.t_access ORDER BY x)"
run_as_user "RUN PLAN '{\"version\": 1, \"result\": \"s\", \"nodes\": [$(read_node t_access '"x"'), ${sort}]}'" | tr '\n' ' '; echo
run_as_user "RUN PLAN '{\"version\": 1, \"result\": \"s\", \"nodes\": [$(read_node t_access '"x"' ', "mode": "parallel"'), ${gather}, ${sort/\"input\": \"r\"/\"input\": \"g\"}]}'" "${cluster[@]}" | tr '\n' ' '; echo

echo "-- the condition of the document cannot return the rows that the policy hides"
run_as_user "RUN PLAN '{\"version\": 1, \"result\": \"s\", \"nodes\": [$(read_node t_access '"x"' ', "filter": "x < 3 OR 1"'), ${sort}]}'" | tr '\n' ' '; echo
run_as_user "RUN PLAN '{\"version\": 1, \"result\": \"r\", \"nodes\": [$(read_node t_access '"x"' ', "filter": "x < 3"')]}'"

echo "-- the policy of a table in the plan of a set and of a scalar"
max_of='{"id": "__plan_scalar_m", "op": "aggregate", "input": "r", "aggregates": ["min(x) AS smallest"]}'
one='{"id": "o", "op": "read", "table": "system.one", "columns": ["dummy"]}'
run_as_user "RUN PLAN '{\"version\": 1, \"result\": \"p\", \"nodes\": [$(read_node t_access '"x"'), ${max_of}, ${one}, {\"id\": \"p\", \"op\": \"project\", \"input\": \"o\", \"columns\": [\"__plan_scalar_m AS smallest\"], \"scalars\": [\"__plan_scalar_m\"]}]}'"
run_as_user "RUN PLAN '{\"version\": 1, \"result\": \"p\", \"nodes\": [$(read_node t_access '"x"' '' __plan_set_r), ${one}, {\"id\": \"p\", \"op\": \"project\", \"input\": \"o\", \"columns\": [\"toUInt64(1) IN __plan_set_r AS has_1\", \"toUInt64(4) IN __plan_set_r AS has_4\"], \"sets\": [\"__plan_set_r\"]}]}'"

echo "-- a column without a grant: in the columns, only in the condition, in a plan for a cluster, in EXPLAIN, in a set"
run_as_user "RUN PLAN '{\"version\": 1, \"result\": \"r\", \"nodes\": [$(read_node t_access '"x", "secret"')]}'"
run_as_user "RUN PLAN '{\"version\": 1, \"result\": \"r\", \"nodes\": [$(read_node t_access '"x"' ", \"filter\": \"secret = ''s4''\"")]}'"
run_as_user "RUN PLAN '{\"version\": 1, \"result\": \"g\", \"nodes\": [$(read_node t_access '"secret"' ', "mode": "parallel"'), ${gather}]}'" "${cluster[@]}"
run_as_user "EXPLAIN RUN PLAN '{\"version\": 1, \"result\": \"r\", \"nodes\": [$(read_node t_access '"secret"')]}'"
run_as_user "RUN PLAN '{\"version\": 1, \"result\": \"p\", \"nodes\": [$(read_node t_access '"secret"' '' __plan_set_r), ${one}, {\"id\": \"p\", \"op\": \"project\", \"input\": \"o\", \"columns\": [\"''s4'' IN __plan_set_r AS has\"], \"sets\": [\"__plan_set_r\"]}]}'"

echo "-- a table without a grant: a read node, the name of a table in an expression"
run_as_user "RUN PLAN '{\"version\": 1, \"result\": \"r\", \"nodes\": [$(read_node t_no_access '"y"')]}'"
run_as_user "RUN PLAN '{\"version\": 1, \"result\": \"r\", \"nodes\": [$(read_node t_access '"x"' ", \"filter\": \"x IN ${db}.t_no_access\"")]}'"

echo "-- a text of the document is one expression or one name, not a part of a query"
run_as_user "RUN PLAN '{\"version\": 1, \"result\": \"r\", \"nodes\": [$(read_node t_access '"x"' ", \"filter\": \"1) UNION ALL SELECT y FROM ${db}.t_no_access WHERE (1\"")]}'"
run_as_user "RUN PLAN '{\"version\": 1, \"result\": \"r\", \"nodes\": [$(read_node t_access '"x"' ", \"filter\": \"x IN (SELECT y FROM ${db}.t_no_access)\"")]}'"
run_as_user "RUN PLAN '{\"version\": 1, \"result\": \"r\", \"nodes\": [{\"id\": \"r\", \"op\": \"read\", \"table\": \"numbers(3)\", \"columns\": [\"number\"]}]}'"

${CLICKHOUSE_CLIENT} -q "
DROP ROW POLICY ${policy} ON ${db}.t_access;
DROP USER ${user};
DROP TABLE t_access;
DROP TABLE t_no_access;
"
