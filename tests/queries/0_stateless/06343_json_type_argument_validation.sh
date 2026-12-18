#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Validation of the argument list of the JSON type (createObject in
# src/DataTypes/DataTypeObject.cpp). The accepted forms, the parameter names and
# their limits are documented in docs/reference/data-types/newjson.mdx
# ("To declare a column of JSON type" and the parameter table that follows it).
# This is a .sh test because one accepted form cannot be written in SQL: the SQL
# parser attaches no argument list at all for `JSON()`, so an argument list that
# is present but empty is submitted as a JSON AST (clickhouse_json dialect).

echo "-- an empty argument list declares the plain JSON type"
$CLICKHOUSE_CLIENT --enable_json_ast_dialect 1 --dialect clickhouse_json -q \
    '{"type":"CreateQuery","table":"t_json_arguments","columns_list":{"type":"Columns definition","columns":{"type":"ExpressionList","children":[{"type":"ColumnDeclaration","name":"c","data_type":{"type":"DataType","name":"JSON","arguments":{"type":"ExpressionList","children":[]}}}]}},"storage":{"type":"Storage","engine":{"type":"Function","name":"Memory","kind":"TABLE_ENGINE"}}}'
$CLICKHOUSE_CLIENT -q "SELECT type FROM system.columns WHERE database = currentDatabase() AND table = 't_json_arguments'"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_json_arguments"

echo "-- a parameter above the limit of the parameter is rejected"
# max_dynamic_types up to 254, max_dynamic_paths up to 10000.
$CLICKHOUSE_CLIENT -q "SELECT toTypeName(CAST('{}', 'JSON(max_dynamic_types=100000)'))" 2>&1 | grep -o -m1 UNEXPECTED_AST_STRUCTURE
$CLICKHOUSE_CLIENT -q "SELECT toTypeName(CAST('{}', 'JSON(max_dynamic_paths=100000)'))" 2>&1 | grep -o -m1 UNEXPECTED_AST_STRUCTURE

echo "-- a parameter that is not an unsigned integer is rejected"
$CLICKHOUSE_CLIENT -q "SELECT toTypeName(CAST('{}', 'JSON(max_dynamic_types=-1)'))" 2>&1 | grep -o -m1 UNEXPECTED_AST_STRUCTURE
$CLICKHOUSE_CLIENT -q "SELECT toTypeName(CAST('{}', 'JSON(max_dynamic_paths=1.5)'))" 2>&1 | grep -o -m1 UNEXPECTED_AST_STRUCTURE

echo "-- SKIP and SKIP REGEXP keep their paths out of the parsed object"
$CLICKHOUSE_CLIENT -q "SELECT JSONAllPathsWithTypes(CAST('{\"a\":1,\"b\":2,\"c\":3}', 'JSON(SKIP b, SKIP REGEXP ''^c'')'))"

echo "-- 1000 typed paths are accepted, one more is not"
$CLICKHOUSE_CLIENT -q "SELECT CAST('{\"p999\":7}', 'JSON(p' || arrayStringConcat(range(1000), ' Int8, p') || ' Int8)').p999"
$CLICKHOUSE_CLIENT -q "SELECT CAST('{\"p999\":7}', 'JSON(p' || arrayStringConcat(range(1001), ' Int8, p') || ' Int8)').p999" 2>&1 | grep -o -m1 BAD_ARGUMENTS
