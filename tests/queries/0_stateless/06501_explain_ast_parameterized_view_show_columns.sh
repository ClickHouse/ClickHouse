#!/usr/bin/env bash
# `EXPLAIN AST optimize = 1` shows the definition of a parameterized view, used at any depth, only to a user with
# `SHOW COLUMNS` on the view, which is what `SHOW CREATE` requires. Other users get the query as written.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -m --query "
    DROP USER IF EXISTS ${user};
    CREATE TABLE base (x UInt32, s String) ENGINE = MergeTree ORDER BY x;
    CREATE VIEW pv_definer DEFINER = CURRENT_USER SQL SECURITY DEFINER AS
        SELECT x, s FROM base WHERE x < {n:UInt32} AND s != 'definition_marker';
    CREATE VIEW pv_invoker SQL SECURITY INVOKER AS
        SELECT x, s FROM base WHERE x < {n:UInt32} AND s != 'definition_marker';
    CREATE VIEW numbers AS SELECT x FROM base WHERE x < {n:UInt32} AND s != 'definition_marker';
    CREATE VIEW \`a.b.c\` AS SELECT x FROM base WHERE x < {n:UInt32} AND s != 'definition_marker';
    CREATE USER ${user} NOT IDENTIFIED;
"

# Prints the lines of the AST with the view call and with the literal from the view definition.
explain_as_user()
{
    echo "$1"
    ${CLICKHOUSE_CLIENT} --user "${user}" --query "EXPLAIN AST optimize = 1 $1" 2>&1 \
        | grep -oE "TableIdentifier .*|Function (pv_[a-z]+|numbers|a\.b\.c)|Literal .*definition_marker|\([A-Z_]+\)$" | sort -u
}

explain_all_as_user()
{
    for view in pv_definer pv_invoker; do
        explain_as_user "SELECT x FROM ${view}(n = 3)"
        explain_as_user "SELECT x FROM (SELECT x FROM ${view}(n = 3))"
        explain_as_user "WITH c AS (SELECT x FROM ${view}(n = 3)) SELECT x FROM c"
        explain_as_user "SELECT x FROM ${view}"
        explain_as_user "SELECT x FROM (SELECT x FROM ${CLICKHOUSE_DATABASE}.${view})"
        # Not a `SELECT`, so `EXPLAIN SYNTAX` rewrites the query like `EXPLAIN AST` does.
        ${CLICKHOUSE_CLIENT} --user "${user}" --query "EXPLAIN SYNTAX oneline = 1 INSERT INTO base SELECT x, s FROM ${view}(n = 3)" 2>&1 \
            | sed "s/${CLICKHOUSE_DATABASE}\.//g" | grep -oE "^INSERT.*|\([A-Z_]+\)$"
    done
}

echo "-- no grants"
${CLICKHOUSE_CLIENT} --user "${user}" --query "EXPLAIN AST optimize = 1 SELECT x FROM pv_definer(n = 3)"
explain_all_as_user

echo "-- SELECT on the table behind the view"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.base TO ${user}"
explain_all_as_user

echo "-- a view named like a table function, and one with dots in the name"
explain_as_user "SELECT x FROM numbers(n = 3)"
explain_as_user "SELECT x FROM \`a.b.c\`(n = 3)"

echo "-- and SELECT(x) on the views"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(x) ON ${CLICKHOUSE_DATABASE}.pv_definer TO ${user}"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(x) ON ${CLICKHOUSE_DATABASE}.pv_invoker TO ${user}"
explain_all_as_user

echo "-- and SELECT on the views"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.pv_definer TO ${user}"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.pv_invoker TO ${user}"
explain_all_as_user

${CLICKHOUSE_CLIENT} --query "DROP USER ${user}"
