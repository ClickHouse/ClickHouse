#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ASTInsertQuery::readJSON` accepts the destination of an insert also as the string `database_name`/`table_name`
# (`table_id`) form, which the SQL parser never produces. It hashed differently from the `database`/`table`
# identifiers, so a rule stored from SQL did not match the same insert sent in the `clickhouse_json` dialect
# in that form, and a client could bypass a `REJECT` rule. Both forms must be rejected.
# Rule names are global; make them unique per test database so the test is parallel-safe.

RULE="rule_json_insert_table_id_${CLICKHOUSE_DATABASE}"
QUERY="INSERT INTO ${CLICKHOUSE_DATABASE}.t SELECT 1"

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t (x UInt8) ENGINE = Memory;
    CREATE RULE ${RULE} AS (${QUERY}) REJECT WITH 'blocked';
"

$CLICKHOUSE_CLIENT --query_rules "${RULE}" --query "${QUERY}" 2>&1 | grep -o -m1 "REWRITE_RULE_REJECTION" || echo "SQL: not rejected"

SELECT_JSON='{"type":"SelectWithUnionQuery","union_mode":"UNION_DEFAULT","list_of_selects":{"type":"ExpressionList","children":[{"type":"SelectQuery","select":{"type":"ExpressionList","children":[{"type":"Literal","value":{"field_type":"UInt64","value":1}}]}}]}}'
QUERY_JSON="{\"type\":\"InsertQuery\",\"database_name\":\"${CLICKHOUSE_DATABASE}\",\"table_name\":\"t\",\"select\":${SELECT_JSON}}"

# The `table_id` form is formatted like the SQL query.
$CLICKHOUSE_CLIENT --query "SELECT formatQueryFromJSON('${QUERY_JSON}') = formatQuerySingleLine('${QUERY}')"

$CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&dialect=clickhouse_json&enable_json_ast_dialect=1&query_rules=${RULE}" --data-binary "$QUERY_JSON" | grep -o -m1 "REWRITE_RULE_REJECTION" || echo "JSON: not rejected"

# A `database_name` without a `table_name` is not a destination.
$CLICKHOUSE_CLIENT --query "SELECT formatQueryFromJSON('{\"type\":\"InsertQuery\",\"database_name\":\"db\",\"table\":{\"type\":\"Identifier\",\"name\":\"t\"},\"select\":${SELECT_JSON}}')" 2>&1 | grep -o -m1 "BAD_ARGUMENTS"

$CLICKHOUSE_CLIENT --query "
    SELECT count() FROM t;
    DROP RULE ${RULE};
    DROP TABLE t;
"
