#!/usr/bin/env bash
# A view with `SQL SECURITY DEFINER` reads its table as its definer, and `RUN PLAN` reads it as the user who runs the document. The
# same row policy can give other rows to the other user, so the export refuses such a view. A document gives no more access
# than a query of the same user.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

definer="definer_${CLICKHOUSE_DATABASE}"
reader="reader_${CLICKHOUSE_DATABASE}"
role="role_${CLICKHOUSE_DATABASE}"
table="${CLICKHOUSE_DATABASE}.people"
options=(--allow_experimental_query_plan_document 1 --enable_parallel_replicas 0 --automatic_parallel_replicas_mode 0
    --make_distributed_plan 0 --sql_security_view_isolation transparent)
document='{"version": 1, "result": "r", "nodes": [{"id": "r", "op": "read", "table": "'$table'", "columns": ["name"]}]}'

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE people (name String, dept String) ENGINE = MergeTree ORDER BY name;
    CREATE TABLE people_without_policy (name String) ENGINE = MergeTree ORDER BY name;
    INSERT INTO people VALUES ('Ann', 'sales'), ('Bob', 'hr');
    INSERT INTO people_without_policy VALUES ('Eve');
    CREATE ROLE $role;
    CREATE USER $definer SETTINGS sql_security_view_isolation = 'transparent';
    CREATE USER $reader;
    GRANT $role TO $definer;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO $definer;
    CREATE ROW POLICY policy_of_role ON $table USING dept = if(has(currentRoles(), '$role'), 'hr', 'sales') TO ALL;
    CREATE VIEW view_of_definer DEFINER = $definer SQL SECURITY DEFINER AS SELECT name FROM people;
    CREATE VIEW view_of_invoker SQL SECURITY INVOKER AS SELECT name FROM people;
    CREATE VIEW view_without_policy DEFINER = $definer SQL SECURITY DEFINER AS SELECT name FROM people_without_policy;
"

for view in view_of_definer view_of_invoker view_without_policy; do
    echo "$view"
    $CLICKHOUSE_CLIENT "${options[@]}" -q "SELECT name FROM $view"
    $CLICKHOUSE_CLIENT "${options[@]}" -q "EXPLAIN plan_document = 1 SELECT name FROM $view FORMAT TSVRaw" 2>&1 \
        | grep -oE 'as another user or with other roles, and the table has a row policy|"op": "read"' | sort -u
done

echo "the reader has no grant: the query, then the document"
$CLICKHOUSE_CLIENT "${options[@]}" --user "$reader" -q "SELECT name FROM $table" 2>&1 | grep -o "(ACCESS_DENIED)" | sort -u
$CLICKHOUSE_CLIENT "${options[@]}" --user "$reader" -q "RUN PLAN '$document'" 2>&1 | grep -o "(ACCESS_DENIED)" | sort -u
echo "the reader has a grant"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON $table TO $reader"
$CLICKHOUSE_CLIENT "${options[@]}" --user "$reader" -q "SELECT name FROM $table"
$CLICKHOUSE_CLIENT "${options[@]}" --user "$reader" -q "RUN PLAN '$document'"

$CLICKHOUSE_CLIENT -m -q "
    DROP VIEW view_of_definer;
    DROP VIEW view_of_invoker;
    DROP VIEW view_without_policy;
    DROP ROW POLICY policy_of_role ON $table;
    DROP USER $definer, $reader;
    DROP ROLE $role;
    DROP TABLE people;
    DROP TABLE people_without_policy;
"
