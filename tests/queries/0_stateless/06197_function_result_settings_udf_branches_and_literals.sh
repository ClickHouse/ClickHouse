#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# SQL UDFs are global, so their names include the database of the test.
text_length="f_text_length_${CLICKHOUSE_DATABASE}"
branch="f_branch_${CLICKHOUSE_DATABASE}"
alias_leaf="f_alias_leaf_${CLICKHOUSE_DATABASE}"
alias_outer="f_alias_outer_${CLICKHOUSE_DATABASE}"
shadow_leaf="f_shadow_leaf_${CLICKHOUSE_DATABASE}"
shadow_outer="f_shadow_outer_${CLICKHOUSE_DATABASE}"
attach_column="f_attach_column_${CLICKHOUSE_DATABASE}"
chain="f_chain_${CLICKHOUSE_DATABASE}_"

drop_functions="DROP FUNCTION IF EXISTS $text_length; DROP FUNCTION IF EXISTS $branch; DROP FUNCTION IF EXISTS $alias_leaf;
DROP FUNCTION IF EXISTS $alias_outer; DROP FUNCTION IF EXISTS $shadow_leaf; DROP FUNCTION IF EXISTS $shadow_outer;
DROP FUNCTION IF EXISTS $attach_column;"
for i in {0..20}; do drop_functions+=" DROP FUNCTION IF EXISTS ${chain}$i;"; done
trap '$CLICKHOUSE_CLIENT -m -q "$drop_functions"' EXIT

# A SAMPLE BY key with a UDF called in a branch of a conditional prunes by the stored key only if its settings did not change.
$CLICKHOUSE_CLIENT -m -q "
SET use_query_condition_cache = 0, optimize_move_to_prewhere = 0;

CREATE FUNCTION $text_length AS x -> length(toString(x));
CREATE FUNCTION $branch AS x -> if(x, $text_length(x), 0);
CREATE TABLE t_udf_in_branch (b Bool) ENGINE = MergeTree
ORDER BY toUInt8(arrayMap($branch, [b])[1] * 40) SAMPLE BY toUInt8(arrayMap($branch, [b])[1] * 40) SETTINGS index_granularity = 1;
INSERT INTO t_udf_in_branch VALUES (true), (true), (true), (true);
SELECT 'udf in branch expected', count() FROM t_udf_in_branch WHERE toUInt8(arrayMap($branch, [b])[1] * 40) < 128
SETTINGS bool_true_representation = 'yes', use_primary_key = 0;
SELECT 'udf in branch', count() FROM t_udf_in_branch SAMPLE 0.5 SETTINGS bool_true_representation = 'yes';

-- An alias of a parameter names the element of a tuple.
CREATE FUNCTION $alias_leaf AS x -> tuple(x AS one);
CREATE FUNCTION $alias_outer AS x -> toTypeName($alias_leaf(1));
CREATE TABLE t_parameter_alias (n UInt64) ENGINE = MergeTree
ORDER BY cityHash64(n, arrayMap($alias_outer, [n])[1]) SAMPLE BY cityHash64(n, arrayMap($alias_outer, [n])[1])
SETTINGS index_granularity = 1;
INSERT INTO t_parameter_alias SELECT number FROM numbers(100) SETTINGS enable_named_columns_in_function_tuple = 0;
SELECT 'parameter alias expected', count() FROM t_parameter_alias WHERE cityHash64(n, arrayMap($alias_outer, [n])[1]) < 9223372036854775808
SETTINGS enable_named_columns_in_function_tuple = 1, use_primary_key = 0;
SELECT 'parameter alias', count() FROM t_parameter_alias SAMPLE 0.5 SETTINGS enable_named_columns_in_function_tuple = 1;

-- The inner lambda binds its own string parameter, even when the outer SQL UDF receives a number.
CREATE FUNCTION $shadow_leaf AS x -> arrayMap(x -> splitByChar(',', x), ['a,b']);
CREATE FUNCTION $shadow_outer AS unused -> $shadow_leaf(1);
CREATE TABLE t_shadow (n UInt64) ENGINE = MergeTree ORDER BY cityHash64(n, arrayMap($shadow_outer, [n]));
INSERT INTO t_shadow VALUES (1);
SELECT 'shadowed parameter', n FROM t_shadow;

-- A column with the name of a UDF in a call folded into a constant does not build the body of the UDF.
CREATE TABLE t_column_named_as_udf (n UInt64, $attach_column UInt64) ENGINE = MergeTree ORDER BY cityHash64(n, toTypeName($attach_column));
INSERT INTO t_column_named_as_udf VALUES (42, 0);
DETACH TABLE t_column_named_as_udf;
CREATE FUNCTION $attach_column AS x -> toDateTime(1, 'Invalid/Zone');
ATTACH TABLE t_column_named_as_udf;
SELECT 'column named as udf', n FROM t_column_named_as_udf;

DROP TABLE t_udf_in_branch;
DROP TABLE t_parameter_alias;
DROP TABLE t_shadow;
DROP TABLE t_column_named_as_udf;
"

# A UDF passed by name twice in each of a chain of UDFs is visited once.
{
    echo "CREATE FUNCTION ${chain}0 AS x -> x;"
    for i in {1..20}; do
        echo "CREATE FUNCTION ${chain}$i AS x -> arrayMap(${chain}$((i - 1)), [x])[1] + arrayMap(${chain}$((i - 1)), [x])[1];"
    done
    echo "CREATE TABLE t_udf_chain (n UInt64) ENGINE = MergeTree ORDER BY n + if(1, 1, plus(no_such_column, arrayMap(${chain}20, [n])[1]));"
    echo "SELECT 'udf chain', count() FROM t_udf_chain;"
    echo "DROP TABLE t_udf_chain;"
} | $CLICKHOUSE_CLIENT -m

# A key is used if the setting cannot change it.
$CLICKHOUSE_CLIENT -m -q "
SET use_query_condition_cache = 0, optimize_move_to_prewhere = 0;

CREATE TABLE t_json_number (s String) ENGINE = MergeTree ORDER BY JSONExtract(s, 'a', 'UInt64') SETTINGS index_granularity = 1;
INSERT INTO t_json_number VALUES ('{\"a\":1,\"b\":[[[[1]]]]}');
SELECT 'json number', count() FROM t_json_number WHERE JSONExtract(s, 'a', 'UInt64') = 1
SETTINGS force_primary_key = 1, input_format_json_max_depth = 1;

CREATE TABLE t_json_raw (s String) ENGINE = MergeTree ORDER BY JSONExtractRaw(s, 'a') SETTINGS index_granularity = 1;
INSERT INTO t_json_raw VALUES ('{\"a\":[[[1]]]}');
SELECT 'json raw', count() FROM t_json_raw WHERE JSONExtractRaw(s, 'a') = '' SETTINGS input_format_json_max_depth = 2;

CREATE TABLE t_unix_timestamp_of_number (n UInt64) ENGINE = MergeTree ORDER BY toUnixTimestamp(n);
INSERT INTO t_unix_timestamp_of_number VALUES (1);
SELECT 'unix timestamp of number', count() FROM t_unix_timestamp_of_number WHERE toUnixTimestamp(n) = 1
SETTINGS force_primary_key = 1, date_time_overflow_behavior = 'throw';

CREATE TABLE t_enum_literal (e Enum8('ok' = 1, 'bad' = 2)) ENGINE = MergeTree ORDER BY (e = 'ok') SETTINGS index_granularity = 1;
INSERT INTO t_enum_literal VALUES ('ok'), ('bad');
SELECT 'enum literal', count() FROM t_enum_literal WHERE e = 'ok' SETTINGS force_primary_key = 1, validate_enum_literals_in_operators = 1;

-- A literal that is not a name of the Enum is compared as a number when validated.
CREATE TABLE t_enum_number_literal (e Enum8('ok' = 1, 'bad' = 2)) ENGINE = MergeTree ORDER BY (e = '1') SETTINGS index_granularity = 1;
INSERT INTO t_enum_number_literal VALUES ('ok'), ('bad');
SELECT 'enum number literal', count() FROM t_enum_number_literal WHERE (e = '1') = 1 SETTINGS validate_enum_literals_in_operators = 1;

-- A JSON value cast to another JSON type with a time in another time zone.
CREATE TABLE t_json_cast (j JSON(d DateTime('UTC'))) ENGINE = MergeTree
ORDER BY toUnixTimestamp((j::JSON(d DateTime('America/New_York'))).d) SETTINGS index_granularity = 1;
INSERT INTO t_json_cast VALUES ('{\"d\":\"2024-01-15 21:30:00\"}');
SELECT 'json cast', count() FROM t_json_cast WHERE toUnixTimestamp((j::JSON(d DateTime('America/New_York'))).d) = 1705372200
SETTINGS json_use_optimized_type_conversion = 0;

-- Dates compared with times by hasAny are at the midnight of the session time zone.
CREATE TABLE t_has_any (d Date32, dt DateTime('UTC')) ENGINE = MergeTree ORDER BY hasAny([d], [dt]) SETTINGS index_granularity = 1;
INSERT INTO t_has_any SETTINGS session_timezone = 'UTC' VALUES ('2024-01-02', '2024-01-01 10:00:00');
SELECT 'has any', count() FROM t_has_any WHERE hasAny([d], [dt]) = 1 SETTINGS session_timezone = 'Pacific/Kiritimati';

DROP TABLE t_json_number;
DROP TABLE t_json_raw;
DROP TABLE t_unix_timestamp_of_number;
DROP TABLE t_enum_literal;
DROP TABLE t_enum_number_literal;
DROP TABLE t_json_cast;
DROP TABLE t_has_any;
"
