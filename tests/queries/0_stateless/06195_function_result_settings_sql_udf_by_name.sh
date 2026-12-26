#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# SQL UDFs are global, so their names include the database of the test.
bool_text="f_bool_text_${CLICKHOUSE_DATABASE}"
leaf="f_leaf_${CLICKHOUSE_DATABASE}"
wrap="f_wrap_${CLICKHOUSE_DATABASE}"
tuple_type="f_tuple_type_${CLICKHOUSE_DATABASE}"
column="f_column_${CLICKHOUSE_DATABASE}"
folded="f_folded_${CLICKHOUSE_DATABASE}"
dead_inner="f_dead_inner_${CLICKHOUSE_DATABASE}"
dead_outer="f_dead_outer_${CLICKHOUSE_DATABASE}"
live_outer="f_live_outer_${CLICKHOUSE_DATABASE}"
live_inner="f_live_inner_${CLICKHOUSE_DATABASE}"
shadow="f_shadow_${CLICKHOUSE_DATABASE}"

trap '$CLICKHOUSE_CLIENT -q "DROP FUNCTION IF EXISTS $bool_text; DROP FUNCTION IF EXISTS $wrap; DROP FUNCTION IF EXISTS $leaf; DROP FUNCTION IF EXISTS $tuple_type; DROP FUNCTION IF EXISTS $column; DROP FUNCTION IF EXISTS $folded; DROP FUNCTION IF EXISTS $dead_outer; DROP FUNCTION IF EXISTS $dead_inner; DROP FUNCTION IF EXISTS $live_outer; DROP FUNCTION IF EXISTS $live_inner; DROP FUNCTION IF EXISTS $shadow"' EXIT

# A SAMPLE BY key calling a UDF passed by name to a higher-order function prunes by the stored key only if the settings of the
# functions in the UDF did not change.
$CLICKHOUSE_CLIENT -m -q "
SET use_query_condition_cache = 0, optimize_move_to_prewhere = 0;

CREATE FUNCTION $bool_text AS b -> toString(true);
CREATE TABLE t_udf_by_name (n UInt64, b Bool) ENGINE = MergeTree
ORDER BY cityHash64(n, arrayMap($bool_text, [b])[1]) SAMPLE BY cityHash64(n, arrayMap($bool_text, [b])[1])
SETTINGS index_granularity = 1;
INSERT INTO t_udf_by_name SELECT number, true FROM numbers(100);
SELECT 'udf by name expected', count() FROM t_udf_by_name WHERE cityHash64(n, arrayMap($bool_text, [b])[1]) < 9223372036854775808
SETTINGS bool_true_representation = 'yes', use_primary_key = 0;
SELECT 'udf by name', count() FROM t_udf_by_name SAMPLE 0.5 SETTINGS bool_true_representation = 'yes';

CREATE FUNCTION $leaf AS x -> concat('a', toString(x));
CREATE FUNCTION $wrap AS y -> length($leaf(y));
CREATE TABLE t_nested_udf_by_name (b Bool) ENGINE = MergeTree
ORDER BY toUInt8(arrayMap($wrap, [b])[1] * 30) SAMPLE BY toUInt8(arrayMap($wrap, [b])[1] * 30) SETTINGS index_granularity = 1;
INSERT INTO t_nested_udf_by_name SELECT true FROM numbers(8);
SELECT 'nested udf by name expected', count() FROM t_nested_udf_by_name WHERE toUInt8(arrayMap($wrap, [b])[1] * 30) < 128
SETTINGS bool_true_representation = 'yes', use_primary_key = 0;
SELECT 'nested udf by name', count() FROM t_nested_udf_by_name SAMPLE 0.5 SETTINGS bool_true_representation = 'yes';

CREATE FUNCTION $tuple_type AS x -> toTypeName(tuple(1 AS one));
CREATE TABLE t_udf_tuple_alias (n UInt64) ENGINE = MergeTree
ORDER BY cityHash64(n, arrayMap($tuple_type, [n])[1]) SAMPLE BY cityHash64(n, arrayMap($tuple_type, [n])[1])
SETTINGS index_granularity = 1;
INSERT INTO t_udf_tuple_alias SELECT number FROM numbers(100);
SELECT 'udf tuple alias expected', count() FROM t_udf_tuple_alias WHERE cityHash64(n, arrayMap($tuple_type, [n])[1]) < 9223372036854775808
SETTINGS enable_named_columns_in_function_tuple = 1, use_primary_key = 0;
SELECT 'udf tuple alias', count() FROM t_udf_tuple_alias SAMPLE 0.5 SETTINGS enable_named_columns_in_function_tuple = 1;

-- Also inside a call folded into a constant.
CREATE FUNCTION $folded AS x -> tuple(x AS one);
CREATE TABLE t_udf_in_folded_call (n UInt64) ENGINE = MergeTree
ORDER BY cityHash64(n, toTypeName(arrayMap($folded, [n]))) SAMPLE BY cityHash64(n, toTypeName(arrayMap($folded, [n])))
SETTINGS index_granularity = 1;
INSERT INTO t_udf_in_folded_call SELECT number FROM numbers(100) SETTINGS enable_named_columns_in_function_tuple = 0;
SELECT 'udf in folded call expected', count() FROM t_udf_in_folded_call
WHERE cityHash64(n, toTypeName(arrayMap($folded, [n]))) < 9223372036854775808
SETTINGS enable_named_columns_in_function_tuple = 1, use_primary_key = 0;
SELECT 'udf in folded call', count() FROM t_udf_in_folded_call SAMPLE 0.5 SETTINGS enable_named_columns_in_function_tuple = 1;

-- A column with the name of a UDF is a column.
CREATE TABLE t_column_named_as_udf ($column UInt64) ENGINE = MergeTree ORDER BY plus($column, 1);
INSERT INTO t_column_named_as_udf VALUES (1);
CREATE FUNCTION $column AS $column -> plus($column, 1);
DETACH TABLE t_column_named_as_udf;
ATTACH TABLE t_column_named_as_udf;
SELECT 'column named as udf', count() FROM t_column_named_as_udf;

-- An unreachable branch is not checked, also when it passes an invalid UDF by name.
CREATE TABLE t_udf_in_unreachable_branch (x UInt64) ENGINE = MergeTree ORDER BY x + if(1, 1, arrayMap($dead_outer, [x])[1]);
INSERT INTO t_udf_in_unreachable_branch VALUES (42);
DETACH TABLE t_udf_in_unreachable_branch;
CREATE FUNCTION $dead_inner AS y -> y;
CREATE FUNCTION $dead_outer AS y -> $dead_inner(y, y);
ATTACH TABLE t_udf_in_unreachable_branch;
SELECT 'udf in unreachable branch', x FROM t_udf_in_unreachable_branch;

-- Also inside the body of a UDF passed by name.
CREATE FUNCTION $live_outer AS y -> if(1, y + 1, $live_inner(y, y));
CREATE TABLE t_udf_with_unreachable_call (n UInt64) ENGINE = MergeTree ORDER BY arrayMap($live_outer, [n])[1];
INSERT INTO t_udf_with_unreachable_call VALUES (42);
DETACH TABLE t_udf_with_unreachable_call;
CREATE FUNCTION $live_inner AS z -> z;
ATTACH TABLE t_udf_with_unreachable_call;
SELECT 'udf with unreachable call', n FROM t_udf_with_unreachable_call;

-- A parameter of a lambda with the name of a UDF is the parameter.
CREATE TABLE t_parameter_named_as_udf (n UInt64) ENGINE = MergeTree ORDER BY arrayMap($shadow -> toTypeName(plus($shadow, 1)), [n])[1];
INSERT INTO t_parameter_named_as_udf VALUES (1);
DETACH TABLE t_parameter_named_as_udf;
CREATE FUNCTION $shadow AS y -> $live_inner(y, y);
ATTACH TABLE t_parameter_named_as_udf;
SELECT 'parameter named as udf', count() FROM t_parameter_named_as_udf;

DROP TABLE t_udf_by_name;
DROP TABLE t_nested_udf_by_name;
DROP TABLE t_udf_tuple_alias;
DROP TABLE t_column_named_as_udf;
DROP TABLE t_udf_in_folded_call;
DROP TABLE t_udf_in_unreachable_branch;
DROP TABLE t_udf_with_unreachable_call;
DROP TABLE t_parameter_named_as_udf;
"
