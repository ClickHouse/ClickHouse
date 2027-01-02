#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The PREVIOUS [PRIMARY KEY expr] ORDER BY expr clauses are the previous sorting keys of a MergeTree table.
# A database engine does not have them: the parser does not accept the clauses in CREATE DATABASE, and a query that comes
# as an AST (the `clickhouse_json` dialect) is refused as well. Otherwise the clauses would get into the metadata
# of the database, which could not be parsed when the server starts.

WORKING_DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${WORKING_DIR}"
mkdir -p "${WORKING_DIR}"

LOCAL="$CLICKHOUSE_LOCAL --path ${WORKING_DIR}"

echo "-- SQL"
$LOCAL -q "CREATE DATABASE db_previous ENGINE = Atomic PREVIOUS ORDER BY a" 2>&1 | grep -o -m1 "SYNTAX_ERROR"

# The AST of CREATE DATABASE, with the previous keys of a table definition put into its storage.
previous_keys=$($LOCAL -q "
    SELECT JSONExtractRaw(parseQueryToJSON('CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a PREVIOUS ORDER BY a'), 'storage', 'previous_keys')
    FORMAT TSVRaw")
json=$($LOCAL -q "SELECT parseQueryToJSON('CREATE DATABASE db_previous ENGINE = Atomic') FORMAT TSVRaw")
json_with_previous_keys="${json/\"storage\":\{\"type\":\"Storage\",/\"storage\":\{\"type\":\"Storage\",\"previous_keys\":${previous_keys},}"

echo "-- the AST has the previous keys"
echo "$json_with_previous_keys" | grep -c -F '"previous_keys":{"type":"ExpressionList"'

echo "-- AST"
$LOCAL --enable_json_ast_dialect 1 --dialect clickhouse_json -q "$json_with_previous_keys" 2>&1 | grep -o -m1 "UNKNOWN_ELEMENT_IN_AST"
$LOCAL -q "SELECT count() FROM system.databases WHERE name = 'db_previous'"

echo "-- the same AST without the previous keys creates the database"
$LOCAL --enable_json_ast_dialect 1 --dialect clickhouse_json -q "$json"
$LOCAL -q "SELECT count() FROM system.databases WHERE name = 'db_previous'"

rm -rf "${WORKING_DIR}"
