#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the Parquet format, which is not built in fasttest.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A Parquet variant object read as `JSON(DEFAULT PATH TYPE T)`: non-typed paths are converted to `T`
# both in dynamic paths and in shared data, the same as a `CAST` from `JSON`.
DATA_FILE=$CUR_DIR/data_parquet/05297_variant_json_shared_data.parquet

for T in 'Int64' 'Nullable(Int64)' 'String' 'LowCardinality(String)' 'LowCardinality(Nullable(String))'; do
    TYPE="JSON(DEFAULT PATH TYPE $T, max_dynamic_paths = 2, k0001 UInt8)"
    ${CLICKHOUSE_LOCAL} --query "
        WITH (SELECT dynamicElement(v, 'JSON') FROM file('${DATA_FILE}', Parquet)) AS expected
        SELECT
            '$T',
            toString(v) = toString(expected::$TYPE),
            length(JSONDynamicPaths(v)),
            length(JSONSharedDataPaths(v)),
            v.k0001, toTypeName(v.k0001),
            v.k0500, toTypeName(v.k0500),
            v.k1099, toTypeName(v.k1099)
        FROM file('${DATA_FILE}', Parquet, 'n Int32, v $TYPE')
    "
done

# A value that cannot be converted to `T` is an error, like for typed paths.
DATA_FILE=$CUR_DIR/data_parquet/05296_variant_json_objects.parquet
${CLICKHOUSE_LOCAL} --query "
    SELECT * FROM file('${DATA_FILE}', Parquet, 'n Int32, v JSON(DEFAULT PATH TYPE Int64)')
" 2>&1 | grep -o -m1 'INCORRECT_DATA'

# With `type_json_skip_invalid_typed_paths` such a value is skipped and the path is missing in the row,
# both when the path is a dynamic path and when it goes to shared data.
for max_dynamic_paths in 10 0; do
    ${CLICKHOUSE_LOCAL} --query "
        SELECT n, v, JSONDynamicPaths(v), JSONSharedDataPaths(v)
        FROM file('${DATA_FILE}', Parquet, 'n Int32, v JSON(DEFAULT PATH TYPE UInt8, max_dynamic_paths = $max_dynamic_paths)')
        WHERE n = 1
        SETTINGS type_json_skip_invalid_typed_paths = 1
    "
done

# The skipped value doesn't take a slot of `max_dynamic_paths`: `b.d.e` stays a dynamic path.
${CLICKHOUSE_LOCAL} --query "
    SELECT n, v, JSONDynamicPaths(v), JSONSharedDataPaths(v)
    FROM file('${DATA_FILE}', Parquet, 'n Int32, v JSON(DEFAULT PATH TYPE UInt8, max_dynamic_paths = 2)')
    WHERE n = 1
    SETTINGS type_json_skip_invalid_typed_paths = 1
"

# Writing Dynamic containing JSON(DEFAULT PATH TYPE T) to Parquet and reading it back.
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":1,\"b\":2}' AS JSON(max_dynamic_paths = 1, DEFAULT PATH TYPE Int64)) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_dynamic.parquet"
${CLICKHOUSE_LOCAL} --query "SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_dynamic.parquet', Parquet)"

# Skipping invalid Enum values when reading Parquet Variant into JSON(DEFAULT PATH TYPE Enum8(...)).
${CLICKHOUSE_LOCAL} --query "
    SELECT n, toString(v)
    FROM file('${CUR_DIR}/data_parquet/05296_variant_json_objects.parquet', Parquet, 'n Int32, v JSON(DEFAULT PATH TYPE Enum8(\'hello\'=1, \'world\'=2))')
    WHERE n = 1
    SETTINGS type_json_skip_invalid_typed_paths = 1
"

# Numeric overflow (257 -> UInt8) must be rejected (and skipped with type_json_skip_invalid_typed_paths = 1), not wrapped.
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":257}' AS JSON) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_overflow.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_overflow.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE UInt8)')
" 2>&1 | grep -o -m1 'INCORRECT_DATA'
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_overflow.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE UInt8)')
    SETTINGS type_json_skip_invalid_typed_paths = 1
"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_overflow.parquet', Parquet, 'v JSON(max_dynamic_paths = 0, DEFAULT PATH TYPE UInt8)')
    SETTINGS type_json_skip_invalid_typed_paths = 1
"

# Float64 -> Float32 rounding (e.g. 0.1) must be accepted, matching JSON text input.
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":0.1}' AS JSON) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_float.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_float.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE Float32)')
"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_float.parquet', Parquet, 'v JSON(max_dynamic_paths = 0, DEFAULT PATH TYPE Float32)')
    SETTINGS type_json_skip_invalid_typed_paths = 1
"

# Named Tuple and Map default path types round-trip through Parquet Variant (both dynamic paths and shared data).
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":[1]}' AS JSON(DEFAULT PATH TYPE Tuple(x Int64))) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_tuple.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_tuple.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE Tuple(x Int64))')
"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_tuple.parquet', Parquet, 'v JSON(max_dynamic_paths = 0, DEFAULT PATH TYPE Tuple(x Int64))')
"
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":{\"k\":42}}' AS JSON(DEFAULT PATH TYPE Map(String, Int64))) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_map.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_map.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE Map(String, Int64))')
"

# Nested arrays, unnamed tuples, and nullable tuples round-trip through Parquet Variant.
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":[[1,2],[3]]}' AS JSON(DEFAULT PATH TYPE Array(Array(Int64)))) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_arr_arr.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_arr_arr.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE Array(Array(Int64)))')
"
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":[1,\"hi\"]}' AS JSON(DEFAULT PATH TYPE Tuple(Int64, String))) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_unnamed_tuple.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_unnamed_tuple.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE Tuple(Int64, String))')
"
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":[{\"x\":1},null,{\"x\":2}]}' AS JSON(DEFAULT PATH TYPE Array(Nullable(Tuple(x Int64))))) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_arr_null_tuple.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_arr_null_tuple.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE Array(Nullable(Tuple(x Int64))))')
"

# Fractional float -> integer truncation (1.5 -> 1, -1.5 -> -1) matches JSON text, while out-of-range floats and out-of-domain enum integers are rejected/skipped.
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":1.5,\"b\":-1.5}' AS JSON) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_frac.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_frac.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE Int64)')
"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_frac.parquet', Parquet, 'v JSON(max_dynamic_paths = 0, DEFAULT PATH TYPE Int64)')
    SETTINGS type_json_skip_invalid_typed_paths = 1
"
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":-0.5,\"b\":256.5,\"c\":3,\"d\":0}' AS JSON) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_bad_num.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_bad_num.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE UInt8)')
    SETTINGS type_json_skip_invalid_typed_paths = 1
"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_bad_num.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE Enum8(\'x\'=1, \'y\'=2))')
    SETTINGS type_json_skip_invalid_typed_paths = 1
"

# Array of empty Tuple() must preserve element count when decoded from Parquet Variant (both dynamic paths and shared data).
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(j AS Dynamic) AS v
    FROM format(RowBinary, 'j JSON(DEFAULT PATH TYPE Array(Tuple()))', unhex('01016102'))
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_empty_tuple_arr.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_empty_tuple_arr.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE Array(Tuple()))')
"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_empty_tuple_arr.parquet', Parquet, 'v JSON(max_dynamic_paths = 0, DEFAULT PATH TYPE Array(Tuple()))')
"

# Boundary float 255.5 -> UInt8 must be rejected/skipped (matching JSON text), and quoted fraction "1.5" -> Int64 must truncate to 1.
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":255.5}' AS JSON) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_boundary_255_5.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_boundary_255_5.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE UInt8)')
    SETTINGS type_json_skip_invalid_typed_paths = 1
"
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":\"1.5\"}' AS JSON) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_quoted_frac.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_quoted_frac.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE Int64)')
"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_quoted_frac.parquet', Parquet, 'v JSON(max_dynamic_paths = 0, DEFAULT PATH TYPE Int64)')
    SETTINGS type_json_skip_invalid_typed_paths = 1
"

# Bool coercion matches JSON text (UInt8 range check + boolean normalization): "1.5" -> true, 2 -> true, -1 / 256 / 255.5 rejected/skipped.
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":\"1.5\",\"b\":2,\"c\":-1,\"d\":256,\"e\":255.5,\"f\":0.5}' AS JSON) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_bool_coercion.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_bool_coercion.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE Bool)')
    SETTINGS type_json_skip_invalid_typed_paths = 1
"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_bool_coercion.parquet', Parquet, 'v JSON(max_dynamic_paths = 0, DEFAULT PATH TYPE Bool)')
    SETTINGS type_json_skip_invalid_typed_paths = 1
"

# Structured coercion parity with JSON text: Array -> String emits JSON text, partial/extra Tuple fills defaults/truncates, empty array / unmatched named tuple rejected/skipped.
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":[\"x\",\"y\"],\"b\":[{\"k\":1}]}' AS JSON) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_arr_to_str.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v.a, v.b FROM file('${CLICKHOUSE_TMP}/dpt_arr_to_str.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE String)')
"
${CLICKHOUSE_LOCAL} --query "
    SELECT v.a, v.b FROM file('${CLICKHOUSE_TMP}/dpt_arr_to_str.parquet', Parquet, 'v JSON(max_dynamic_paths = 0, DEFAULT PATH TYPE String)')
"
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":[1],\"b\":[2,\"hi\",99],\"c\":[]}' AS JSON) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_partial_tuple.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_partial_tuple.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE Tuple(Int64, String))')
    SETTINGS type_json_skip_invalid_typed_paths = 1
"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_partial_tuple.parquet', Parquet, 'v JSON(max_dynamic_paths = 0, DEFAULT PATH TYPE Tuple(Int64, String))')
    SETTINGS type_json_skip_invalid_typed_paths = 1
"
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(CAST('{\"a\":{\"x\":1},\"b\":{\"z\":9}}' AS JSON) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_named_tuple.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_named_tuple.parquet', Parquet, 'v JSON(DEFAULT PATH TYPE Tuple(x Int64, y String))')
    SETTINGS type_json_skip_invalid_typed_paths = 1
"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_named_tuple.parquet', Parquet, 'v JSON(max_dynamic_paths = 0, DEFAULT PATH TYPE Tuple(x Int64, y String))')
    SETTINGS type_json_skip_invalid_typed_paths = 1
"

# Flattened duplicate paths where the first occurrence is default(T) or skipped invalid must still be rejected for max_dynamic_paths > 0 (matching max_dynamic_paths = 0).
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(tuple(CAST(0 AS Int64), tuple(CAST(1 AS Int64))::Tuple(b Int64))::Tuple(\`a.b\` Int64, a Tuple(b Int64)) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_dup_default.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_dup_default.parquet', Parquet, 'v JSON(max_dynamic_paths = 1, DEFAULT PATH TYPE Int64)')
" 2>&1 | grep -o -m1 'INCORRECT_DATA'
${CLICKHOUSE_LOCAL} --query "
    SELECT CAST(tuple(CAST('bad' AS String), tuple(CAST(1 AS Int64))::Tuple(b Int64))::Tuple(\`a.b\` String, a Tuple(b Int64)) AS Dynamic) AS v
    FORMAT Parquet
" > "${CLICKHOUSE_TMP}/dpt_dup_invalid.parquet"
${CLICKHOUSE_LOCAL} --query "
    SELECT v FROM file('${CLICKHOUSE_TMP}/dpt_dup_invalid.parquet', Parquet, 'v JSON(max_dynamic_paths = 1, DEFAULT PATH TYPE Int64)')
    SETTINGS type_json_skip_invalid_typed_paths = 1
" 2>&1 | grep -o -m1 'INCORRECT_DATA'
