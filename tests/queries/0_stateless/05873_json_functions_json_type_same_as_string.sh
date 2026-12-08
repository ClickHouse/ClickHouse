#!/usr/bin/env bash
# Tags: no-fasttest, no-flaky-check
# no-fasttest: the Fast test build has neither simdjson nor rapidjson.
# no-flaky-check: it analyzes thousands of function calls, and the thread fuzzer of the flaky check slows each one down.

# Every function of src/Functions/FunctionsJSON.cpp that takes a `JSON` argument (but `JSONExtractLeafValues` and
# `JSONExtractLeafPathsAndValues`, which have their own test) must return for a `JSON` column what it returns for the same
# document as a `String`. The expected side runs the function on the source document where the `JSON` type keeps it
# as is, and on `c::String` where the type normalizes it (dropped nulls and empty objects, sorted keys, a dotted key
# stored as a nested path, typed paths, the text of a float or decimal). Every mismatching (call, row) is printed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The functions write a `DateTime` without a time zone in the server time zone, whatever `session_timezone` is (the section
# `session_timezone` below), so the `String` side is written in it too.
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --session_timezone=$($CLICKHOUSE_CLIENT -q 'SELECT serverTimezone()')"

TYPED="\`a.c\` Int64, d Array(Nullable(Int64)), s String, n Nullable(Int64), lc LowCardinality(String), t Tuple(x Int64, y String), m Map(String, Int64)"

$CLICKHOUSE_CLIENT -q "
CREATE TABLE src (id UInt32, canon UInt8, s String) ENGINE = Memory;
INSERT INTO src VALUES
    (1, 1, '{\"a\":{\"b\":\"x\",\"c\":1},\"d\":[1,2],\"s\":\"hi\"}'),
    (2, 1, '{\"a\":{\"e\":{\"f\":{\"g\":7}}},\"arr\":[{\"k\":1},{\"k\":\"v\",\"w\":[1,2]}],\"d\":[-1,null,3],\"na\":[[1,2],[3]],\"x\":{\"y\":{\"z\":3}}}'),
    (3, 1, '{\"b\":true,\"big\":18446744073709551615,\"f\":1.5,\"g\":0.1,\"h\":-2.25,\"neg\":-3,\"s\":\"12\",\"str\":\"a/b \\\\\"q\\\\\" é\",\"t\":{\"x\":5,\"y\":\"z\"}}'),
    (4, 1, '{\"A\":{\"B\":1},\"S\":\"up\",\"a\":{\"b\":\"low\"},\"s\":\"lo\"}'),
    (5, 1, '{\"m\":{\"k1\":1,\"k2\":-2},\"x\":\"str\"}'),
    (6, 1, '{\"lc\":\"v\",\"x\":42}'),
    (7, 1, '{\"d\":[],\"e\":[]}'),
    (8, 0, '{\"z\":null,\"o\":{},\"n\":null,\"a\":{\"c\":2},\"b\":false}'),
    (9, 0, '{\"a.b\":1}'),
    (10, 0, '{\"a\":5,\"a.b\":1}'),
    (11, 0, '{\"p.q\":{\"r\":2}}'),
    (12, 1, '{\"k%2Eq\":1,\"k\`q\":2}'),
    (13, 1, '{\"a\":5}'),
    (14, 1, '{\"\":{\"a\":42}}'),
    (15, 1, '{}'),
    (16, 1, '{\"f\":1.25e-7,\"n\":-7,\"x\":{\"y\":[1,\"a\",null]}}'),
    (17, 0, '{\"x\":{\"y\":{\"z\":\"deep\"}},\"a\":{\"e\":{\"f\":{\"g\":\"str\"}}},\"d\":[5]}'),
    (18, 0, '{\"a\":42,\"a\":{\"b\":42}}'),
    (19, 0, '{\"a\":{\"b\":42},\"a\":42}');
"

# The expected side reads `o_dyn` (for `j_dyn` and `j_shared`) and `o_typed`: the source document of a canonical row of
# `t`, otherwise the column as `String`. Each table is filled under the settings its calls run with.
create_table()
{
    local name=$1 source=$2 settings=$3 canon=$4
    $CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${name}_0 (id UInt32, canon UInt8, s String, j_dyn JSON, j_shared JSON(max_dynamic_paths = 1), j_typed JSON($TYPED))
        ENGINE = Memory;
    INSERT INTO ${name}_0 SELECT id, canon, s, s, s, s FROM $source $settings;
    CREATE TABLE $name (id UInt32, canon UInt8, s String, j_dyn JSON, j_shared JSON(max_dynamic_paths = 1), j_typed JSON($TYPED),
        o_dyn String, o_typed String) ENGINE = Memory;
    INSERT INTO $name SELECT id, canon, s, j_dyn, j_shared, j_typed, if(canon AND $canon, s, j_dyn::String), j_typed::String
        FROM ${name}_0 $settings;
    "
}

create_table t src "SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 1" 1
create_table te src "SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 1, json_type_escape_dots_in_keys = 1" 0
create_table tn src "SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 1, type_json_skip_null_typed_paths = 1" 0

$CLICKHOUSE_CLIENT -q "CREATE TABLE res (tbl String, call String, id UInt32, r String, e String) ENGINE = Memory"

# One call per line: <function>|<path arguments, each with a leading comma>|<result type of JSONExtract*>.
# With the argument `te` only the paths whose keys contain a dot, and a few result types: with escaped dots the paths of
# the keys change, not the conversion of a value. With the argument `tn` the typed paths, which
# `type_json_skip_null_typed_paths` drops where they are NULL. The CaseInsensitive variants share the conversion with
# the others, so they get the paths that exercise the key lookup.
gen_calls()
{
    local plain=(JSONHas JSONLength JSONKey JSONType JSONExtractInt JSONExtractUInt JSONExtractFloat JSONExtractBool
        JSONExtractString JSONExtractRaw JSONExtractArrayRaw JSONExtractKeysAndValuesRaw JSONExtractKeys)
    local ci=(JSONExtractIntCaseInsensitive JSONExtractUIntCaseInsensitive JSONExtractFloatCaseInsensitive
        JSONExtractBoolCaseInsensitive JSONExtractStringCaseInsensitive JSONExtractRawCaseInsensitive
        JSONExtractArrayRawCaseInsensitive JSONExtractKeysAndValuesRawCaseInsensitive JSONExtractKeysCaseInsensitive)
    local paths=("" "'a'" "'d'" "'s'" "'n'" "'lc'" "'t'" "'m'" "'arr'" "'x'" "'e'" "'f'" "'g'" "'b'" "'big'" "'neg'"
        "'str'" "'na'" "'o'" "'z'" "'A'" "'S'" "'missing'" "''" "'a.b'" "'p.q'" "'a%2Eb'" "'k%2Eq'" "'k\`q'"
        "'a', 'b'" "'a', 'c'" "'a', 'e', 'f'" "'a', 'e', 'f', 'g'" "'x', 'y'" "'x', 'y', 'z'" "'t', 'x'" "'m', 'k1'"
        "'m', 'keys'" "'d', 'size0'" "'a', 'missing'" "'', 'a'" "'A', 'B'" "'p', 'q'" "'p', 'q', 'r'" "'p.q', 'r'"
        "'arr', 'k'" "'a.b', 'c'"
        "1" "-1" "2" "10" "0" "'d', 1" "'d', -1" "'d', 3" "'d', 18446744073709551615" "'arr', 2, 'k'"
        "'arr', 2, 'w', -1" "'a', 1" "'a', -1" "'a', 'e', 'f', 1" "'a', 'e', 'f', 1, 'g'" "'na', 1, 2" "'x', 1"
        "'x', 'y', 3"
        "'D'" "'Str'" "'A', 'b'" "'a', 'B'" "'X', 'Y', 'Z'" "'M', 'K1'"
        "materialize('a')" "materialize('d'), materialize(1)" "'a', materialize('b')" "materialize('x'), 'y', materialize('z')"
        "materialize('f')" "materialize('s')" "materialize('t'), 'x'" "materialize('A')" "materialize('a.b')"
        "materialize(toNullable('s'))" "materialize(toUInt8(2))")
    local ci_paths=("" "'a'" "'A'" "'s'" "'S'" "'D'" "'Str'" "'f'" "'b'" "'missing'" "'a.b'" "'a', 'b'" "'A', 'b'" "'a', 'B'"
        "'A', 'B'" "'X', 'Y', 'Z'" "'M', 'K1'" "'t', 'x'" "1" "'D', -1" "materialize('A')")
    local tpaths=("" "'a'" "'d'" "'s'" "'n'" "'f'" "'b'" "'big'" "'t'" "'m'" "'arr'" "'missing'" "'S'")
    local types=("Int64" "UInt8" "Float64" "Bool" "String" "Nullable(Int64)" "Nullable(String)" "LowCardinality(String)"
        "LowCardinality(Nullable(String))" "Enum8('x' = 1, 'hi' = 2)" "Array(Int64)" "Array(Nullable(String))"
        "Array(Array(Int64))" "Tuple(b String, c Int64)" "Tuple(Int64, Int64)" "Map(String, String)"
        "Map(String, Nullable(Int64))" "Decimal(10, 2)" "DateTime64(3, 'UTC')" "Dynamic" "Variant(Int64, String)" "JSON")
    local kav_types=("Int64" "String" "Nullable(String)" "Array(Int64)" "Tuple(b String, c Int64)" "Map(String, Nullable(Int64))"
        "Dynamic" "JSON")
    local ci_types=("String" "Dynamic" "JSON" "Tuple(b String, c Int64)" "Map(String, Nullable(Int64))")
    if [ "${1:-}" = te ]; then
        paths=("" "'a'" "'A'" "'a.b'" "'p.q'" "'a%2Eb'" "'k%2Eq'" "'a', 'b'" "'a.b', 'c'" "'p', 'q'" "'p', 'q', 'r'"
            "'p.q', 'r'" "1" "materialize('a.b')")
        ci_paths=("${paths[@]}")
        tpaths=("" "'a'" "'a.b'" "'p.q'")
        types=("${ci_types[@]}")
        kav_types=("${ci_types[@]}")
    elif [ "${1:-}" = tn ]; then
        paths=("" "'a'" "'a', 'c'" "'d'" "'d', 1" "'s'" "'n'" "'lc'" "'t'" "'t', 'x'" "'m'" "'m', 'k1'" "'missing'"
            "materialize('s')")
        ci_paths=("'S'" "'n'")
        tpaths=("'a'" "'d'" "'s'" "'n'" "'lc'" "'t'" "'m'" "'missing'")
        types=("Int64" "String" "Nullable(Int64)" "Nullable(String)" "LowCardinality(String)" "Array(Nullable(String))"
            "Dynamic")
        kav_types=("String" "Dynamic")
        ci_types=("String")
    fi
    local f p ty
    printf 'isValidJSON||\n'
    for f in "${plain[@]}"; do
        for p in "${paths[@]}"; do printf '%s|%s|\n' "$f" "${p:+, $p}"; done
    done
    for f in "${ci[@]}"; do
        for p in "${ci_paths[@]}"; do printf '%s|%s|\n' "$f" "${p:+, $p}"; done
    done
    for f in JSONExtract JSONExtractKeysAndValues JSONExtractCaseInsensitive JSONExtractKeysAndValuesCaseInsensitive; do
        local list=("${types[@]}")
        [ $f = JSONExtractKeysAndValues ] && list=("${kav_types[@]}")
        [[ $f == *CaseInsensitive ]] && list=("${ci_types[@]}")
        for ty in "${list[@]}"; do
            for p in "${tpaths[@]}"; do printf '%s|%s|%s\n' "$f" "${p:+, $p}" "$ty"; done
        done
    done
}

# The functions below set REPLY instead of printing, so that generating thousands of calls forks no subshell.

# The SQL string literal of $1.
sql_quote() { local s=${1//\\/\\\\}; REPLY="'${s//\'/\\\'}'"; }

# The printed form of the results of the call of the function $1 with the result type $2 and the arguments $3 on each
# of the columns $4...; a type the value does not show is printed too.
results()
{
    local f=$1 ty=$2 args=$3 of="" c e list=""
    shift 3
    case "$ty" in
        Dynamic) of=dynamicType ;;
        Variant*) of=variantType ;;
        JSON) of=JSONAllPathsWithTypes ;;
    esac
    for c in "$@"; do
        e="$f($c$args)"
        if [ -z "$of" ]; then
            list+=", $e"
        elif [[ $f == JSONExtractKeysAndValues* ]]; then
            list+=", $e, arrayMap(p -> $of(p.2), $e)"
        else
            list+=", $e, $of($e)"
        fi
    done
    REPLY="toString(tuple(${list#, }))"
}

# Reads calls from stdin and writes one INSERT per group of calls of the same function and result type. Each call is run on
# the JSON columns $3 and, for the expected side, on the String columns $4 (one for each JSON column).
build_queries()
{
    local tbl=$1 settings=$2 columns=($3) sources=($4)
    local f args ty tyarg label r group="" key=""
    while IFS='|' read -r f args ty; do
        if [ "$f|$ty" != "$key" ] && [ -n "$group" ]; then
            echo "INSERT INTO res SELECT '$tbl', x.1, id, x.2, x.3 FROM (SELECT id, [${group#,}] AS xs FROM $tbl) ARRAY JOIN xs AS x $settings;"
            group=""
        fi
        key="$f|$ty"
        tyarg=""
        if [ -n "$ty" ]; then sql_quote "$ty"; tyarg=", $REPLY"; fi
        sql_quote "$f(c$args$tyarg)"; label=$REPLY
        results "$f" "$ty" "$args$tyarg" "${columns[@]}"; r=$REPLY
        results "$f" "$ty" "$args$tyarg" "${sources[@]}"
        group+=",($label, $r, $REPLY)"
    done
    [ -n "$group" ] && echo "INSERT INTO res SELECT '$tbl', x.1, id, x.2, x.3 FROM (SELECT id, [${group#,}] AS xs FROM $tbl) ARRAY JOIN xs AS x $settings;"
}

COLUMNS="j_dyn j_shared j_typed"
SOURCES="o_dyn o_dyn o_typed"
echo "calls: $(gen_calls | wc -l) $(gen_calls te | wc -l)"
gen_calls | build_queries t "" "$COLUMNS" "$SOURCES" | $CLICKHOUSE_CLIENT
gen_calls te | build_queries te "SETTINGS json_type_escape_dots_in_keys = 1" "$COLUMNS" "$SOURCES" | $CLICKHOUSE_CLIENT
gen_calls tn | build_queries tn "SETTINGS type_json_skip_null_typed_paths = 1" "$COLUMNS" "$SOURCES" | $CLICKHOUSE_CLIENT

$CLICKHOUSE_CLIENT -q "
SELECT '-- the data: rows, text size, rows whose source is not what the JSON type keeps or whose untyped columns differ (must be 0)';
SELECT 't', count(), sum(length(o_dyn)), sum(length(o_typed)), countIf((canon AND JSONExtractRaw(o_dyn) != JSONExtractRaw(j_dyn::String))
    OR j_shared::String != j_dyn::String) FROM t;
SELECT 'te', count(), sum(length(o_dyn)), sum(length(o_typed)), countIf(j_shared::String != j_dyn::String) FROM te
    SETTINGS json_type_escape_dots_in_keys = 1;
"

# Presentation settings change how a result is printed, never which value is extracted.
PRESENTATION="output_format_float_precision = 2, output_format_json_quote_64bit_integers = 1, output_format_json_quote_64bit_floats = 1,
    output_format_json_quote_decimals = 1, date_time_output_format = 'unix_timestamp', output_format_json_named_tuples_as_objects = 0,
    output_format_json_map_as_array_of_tuples = 1, output_format_json_escape_forward_slashes = 0"
$CLICKHOUSE_CLIENT -q "
CREATE TABLE tp_0 (j_x JSON(dt DateTime64(3, 'UTC'), dec Decimal(10, 2), t Tuple(x Int64, y String), m Map(String, Int64))) ENGINE = Memory;
INSERT INTO tp_0 VALUES ('{\"dt\":\"2020-01-02 03:04:05.678\",\"dec\":1.25,\"t\":{\"x\":1,\"y\":\"a/b\"},\"m\":{\"k\":2},\"f\":1.234,\"u\":18446744073709551615,\"i\":-5}');
CREATE TABLE tp (id UInt32, j_x JSON(dt DateTime64(3, 'UTC'), dec Decimal(10, 2), t Tuple(x Int64, y String), m Map(String, Int64)), o_x String) ENGINE = Memory;
INSERT INTO tp SELECT 1, j_x, j_x::String FROM tp_0;
"
{
    for f in JSONHas JSONLength JSONKey JSONType JSONExtractInt JSONExtractUInt JSONExtractFloat JSONExtractBool JSONExtractString JSONExtractRaw \
        JSONExtractArrayRaw JSONExtractKeysAndValuesRaw JSONExtractKeys; do
        for p in "" "'dt'" "'dec'" "'t'" "'m'" "'f'" "'u'" "'i'" "'t', 'y'"; do printf '%s|%s|\n' "$f" "${p:+, $p}"; done
    done
    for p in "" "'dt'" "'dec'" "'t'" "'m'" "'f'" "'u'"; do printf 'JSONExtract|%s|String\nJSONExtract|%s|Dynamic\n' "${p:+, $p}" "${p:+, $p}"; done
} | build_queries tp "SETTINGS $PRESENTATION" j_x o_x | $CLICKHOUSE_CLIENT

# A float or decimal reads as its text: whole (also negative zero), it is an integer, the string of its digits beyond 64 bits;
# otherwise a Double. A non-finite value is `null`, also with `output_format_json_quote_denormals` (the slice `tq`).
# `j_d` and `j_s` infer the strings `inf` and `nan` as floats of dynamic paths and of the shared data.
F="f32 Float32, fx Float64, dw Decimal(38, 0), d2 Decimal(38, 2), af Array(Float64), d9 Decimal(9, 4), d18 Decimal(18, 6), dx Decimal(76, 20)"
$CLICKHOUSE_CLIENT -q "
CREATE TABLE tf_0 (id UInt32, s String) ENGINE = Memory;
INSERT INTO tf_0 VALUES (1, '{\"f\":1.0,\"f32\":0.0,\"fx\":0.0,\"dw\":0,\"d2\":1.00}'),
    (2, '{\"f\":-0.0,\"f32\":1.5,\"fx\":2.0,\"dw\":123456789012345678901234567890,\"d2\":1.50}'),
    (3, '{\"f\":1e20,\"f32\":-0.0,\"fx\":-0.0,\"dw\":-123456789012345678901234567890,\"d2\":-3.00}'),
    (4, '{\"f\":0.1,\"f32\":1234567800.0,\"fx\":1e300,\"dw\":18446744073709551615,\"d2\":0.01}'),
    (5, '{\"f\":[1.0,-2.5],\"f32\":0.5,\"fx\":\"inf\",\"dw\":18446744073709551616,\"d2\":123456789012345678901234567890.00,\"af\":[\"inf\",1.5]}'),
    (6, '{\"f32\":16777216.0,\"fx\":\"-inf\",\"dw\":9223372036854775807,\"d2\":-123456789012345678901234567890.50,\"af\":[\"-inf\"]}'),
    (7, '{\"f32\":0.25,\"fx\":\"nan\",\"dw\":-9223372036854775809,\"d2\":99.99}'), (8, '{\"f32\":0.1,\"fx\":0.1,\"dw\":-1,\"d2\":0,\"af\":[0.1,2]}'),
    (9, '{\"f32\":19.99,\"fx\":-19.99,\"dw\":99999999999999999999999999999999999999,\"d2\":-0.5}'),
    (10, '{\"f32\":1e-7,\"fx\":3.4e38,\"dw\":7,\"d2\":18446744073709551615.00}'), (11, '{\"fx\":1e19,\"f32\":3e10}'),
    (12, '{\"f32\":1e300,\"af\":[\"nan\"]}'),
    (13, '{\"f32\":-2.75,\"d9\":-12345.6789,\"d18\":123456789012.345678,\"dx\":0.05,\"d2\":92233720368547758.07}'),
    (14, '{\"f32\":-1e-40,\"d9\":0.0001,\"d18\":-0.000001,\"dx\":0.1,\"d2\":92233720368547758.08}'),
    (15, '{\"f32\":-0.1,\"d9\":99999.9999,\"dx\":-12345678901234567890.12345678901234567890,\"d2\":-92233720368547758.09}'),
    (16, '{\"f32\":1e-40,\"dx\":0.00000000000000000001,\"d2\":-92233720368547758.08}');
"
# `JSONExtractInt` of the string `nan` casts NaN to an integer, which is platform-dependent, so it is not called on `fx` and `af`.
for name in tf tq; do
    settings=""
    [ $name = tq ] && settings="SETTINGS output_format_json_quote_denormals = 1"
    $CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${name}_1 (id UInt32, j_x JSON($F), j_d JSON, j_s JSON(max_dynamic_paths = 0)) ENGINE = Memory;
    INSERT INTO ${name}_1 SELECT id, s, s, s FROM tf_0 SETTINGS input_format_json_try_infer_numbers_from_strings = 1;
    CREATE TABLE $name (id UInt32, j_x JSON($F), j_d JSON, j_s JSON(max_dynamic_paths = 0), o_x String, o_d String, o_s String)
        ENGINE = Memory;
    INSERT INTO $name SELECT id, j_x, j_d, j_s, j_x::String, j_d::String, j_s::String FROM ${name}_1;
    "
    {
        for f in JSONHas JSONType JSONExtractBool JSONExtractFloat JSONExtractInt JSONExtractRaw JSONExtractString; do
            for p in "'f'" "'f', 1" "'f32'" "'fx'" "'dw'" "'d2'" "'af'" "'af', 1" "materialize('fx')" "'d9'" "'d18'" "'dx'"; do
                [[ $f = JSONExtractInt && $p = *"'fx'"* ]] || [[ $f = JSONExtractInt && $p = "'af', 1" ]] || printf '%s|%s|\n' "$f" ", $p"
            done
        done
        for p in "'f'" "'f32'" "'fx'" "'dw'" "'d2'" "'af'" "'dx'"; do printf 'JSONExtract|, %s|Dynamic\n' "$p"; done
        for ty in "Decimal(38, 0)" "Decimal(38, 2)" "Nullable(Float64)"; do
            for p in "'fx'" "'dw'" "'d2'" "'dx'"; do printf 'JSONExtract|, %s|%s\n' "$p" "$ty"; done
        done
        printf 'JSONExtract|, %s|%s\n' "'af'" "Array(Nullable(Float64))"
    } | build_queries $name "$settings" "j_x j_d j_s" "o_x o_d o_s" | $CLICKHOUSE_CLIENT
done

# A key named like the internal subcolumn of the distinct paths is looked up like any other key.
K=__special_subcolumn_name_for_distinct_paths_calculation
$CLICKHOUSE_CLIENT -q "
CREATE TABLE tk_0 (id UInt32, s String, j_dyn JSON, j_shared JSON(max_dynamic_paths = 0), j_typed JSON($K.b Int64)) ENGINE = Memory;
INSERT INTO tk_0 SELECT id, s, s, s, s FROM (SELECT number + 1 AS id, ['{\"$K\":{\"b\":7}}', '{\"$K\":{\"c\":\"q\"},\"y\":2}', '{\"x\":1}'][id] AS s
    FROM numbers(3));
CREATE TABLE tk (id UInt32, j_dyn JSON, j_shared JSON(max_dynamic_paths = 0), j_typed JSON($K.b Int64), o_dyn String, o_typed String)
    ENGINE = Memory;
INSERT INTO tk SELECT id, j_dyn, j_shared, j_typed, s, j_typed::String FROM tk_0;
"
{
    for f in JSONHas JSONLength JSONType JSONExtractInt JSONExtractString JSONExtractRaw JSONExtractKeys; do
        for p in "'$K'" "'$K', 'b'" "'$K', 'c'" "materialize('$K'), 'b'" "'$K', materialize('c')"; do printf '%s|, %s|\n' "$f" "$p"; done
    done
    for ty in Int64 String Dynamic; do printf 'JSONExtract|, %s|%s\n' "'$K', 'b'" "$ty"; done
} | build_queries tk "" "j_dyn j_shared j_typed" "o_dyn o_dyn o_typed" | $CLICKHOUSE_CLIENT

# Neither a typed path named like the combined subcolumn `@\`a\`` of the key `a` nor a root SKIP rule changes the lookup of a key.
$CLICKHOUSE_CLIENT <<'EOF'
CREATE TABLE tc_0 (id UInt32, j_dyn JSON, j_typed JSON(`@\`a\`` Int64, `@\`a.b\`` Int64)) ENGINE = Memory;
INSERT INTO tc_0 SELECT id, s, s FROM values('id UInt32, s String', (1, '{"a":42,"@`a`":999}'), (2, '{"@`a`":5}'),
    (3, '{"a":{"b":3},"@`a.b`":8}'), (4, '{"x":1}'));
CREATE TABLE tc (id UInt32, j_dyn JSON, j_typed JSON(`@\`a\`` Int64, `@\`a.b\`` Int64), o_dyn String, o_typed String) ENGINE = Memory;
INSERT INTO tc SELECT id, j_dyn, j_typed, j_dyn::String, j_typed::String FROM tc_0;
CREATE TABLE ts_0 (id UInt32, j_skip JSON(a.b UInt32, SKIP b, SKIP REGEXP '^c$')) ENGINE = Memory;
INSERT INTO ts_0 VALUES (1, '{"a":{"b":1},"b":5,"c":6}'), (2, '{"a":{"b":2,"x":"y"},"c":{"d":1}}');
CREATE TABLE ts (id UInt32, j_skip JSON(a.b UInt32, SKIP b, SKIP REGEXP '^c$'), o_skip String) ENGINE = Memory;
INSERT INTO ts SELECT id, j_skip, j_skip::String FROM ts_0;
EOF
{
    for f in JSONHas JSONLength JSONType JSONExtractInt JSONExtractString JSONExtractRaw JSONExtractKeys; do
        for p in "'a'" "'a', 'b'" "'@\`a\`'" "materialize('a')" "'a', materialize('b')"; do printf '%s|, %s|\n' "$f" "$p"; done
    done
    for ty in Int64 String Dynamic; do printf 'JSONExtract|, %s|%s\n' "'a'" "$ty"; done
} | build_queries tc "" "j_dyn j_typed" "o_dyn o_typed" | $CLICKHOUSE_CLIENT
{
    for f in JSONHas JSONLength JSONType JSONExtractInt JSONExtractRaw JSONExtractKeys JSONExtractKeysAndValuesRaw; do
        for p in "'a'" "'a', 'b'" "'a', 'x'" "materialize('a')"; do printf '%s|, %s|\n' "$f" "$p"; done
    done
} | build_queries ts "" j_skip o_skip | $CLICKHOUSE_CLIENT

# A Bool inside SimpleAggregateFunction is a JSON boolean, and a LowCardinality typed value converts like its dictionary type.
W="b SimpleAggregateFunction(any, Bool), nb SimpleAggregateFunction(any, Nullable(Bool)), ln LowCardinality(Nullable(String)), li LowCardinality(Nullable(Int32))"
for name in tb tbn; do
    settings=""
    [ $name = tbn ] && settings="SETTINGS type_json_skip_null_typed_paths = 1"
    $CLICKHOUSE_CLIENT --allow_suspicious_low_cardinality_types 1 -q "
    CREATE TABLE ${name}_0 (id UInt32, j_w JSON($W)) ENGINE = Memory;
    INSERT INTO ${name}_0 VALUES (1, '{\"b\":true,\"nb\":true,\"ln\":\"x\",\"li\":7}'), (2, '{\"b\":false,\"nb\":null,\"ln\":null,\"li\":null}'),
        (3, '{\"nb\":false,\"ln\":\"12\",\"li\":-3}'), (4, '{}');
    CREATE TABLE $name (id UInt32, j_w JSON($W), o_w String) ENGINE = Memory;
    INSERT INTO $name SELECT id, j_w, j_w::String FROM ${name}_0 $settings;
    "
    {
        for f in JSONHas JSONExtractInt JSONExtractUInt JSONExtractString JSONExtractRaw; do
            for p in "'b'" "'nb'" "'ln'" "'li'" "materialize('b')"; do printf '%s|, %s|\n' "$f" "$p"; done
        done
        for ty in Int64 UInt8 "Nullable(Int64)" String "Nullable(String)"; do
            for p in "'b'" "'nb'" "'ln'" "'li'"; do printf 'JSONExtract|, %s|%s\n' "$p" "$ty"; done
        done
    } | build_queries $name "$settings" j_w o_w | $CLICKHOUSE_CLIENT
done

# The other stored types: as typed paths, in the shared data (`max_dynamic_paths = 0`) and in the shared variant of `Dynamic`
# (`max_dynamic_types = 1`, the types of a path change between the rows). A canonical row lists every typed path in sorted
# order.
X="aj Array(JSON(k Int64)), at Array(Tuple(a Int64, b String)), d32 Date32, dec Decimal(10, 2), dt DateTime('UTC'), dy Dynamic,
    e Enum8('x' = 1, 'y' = 2), fs FixedString(3), i128 Int128, ip IPv4, ip6 IPv6, ma Map(String, Array(Int64)), u UUID, u256 UInt256,
    v Variant(Int64, String)"
$CLICKHOUSE_CLIENT <<EOF
CREATE TABLE tx_0 (id UInt32, canon UInt8, s String) ENGINE = Memory;
INSERT INTO tx_0 VALUES
    (1, 1, '{"aj":[{"k":1},{"k":2,"z":"w"}],"at":[{"a":1,"b":"x"},{"a":2,"b":"y"}],"d32":"2020-01-01","dec":3,"dt":"2020-01-02 13:04:05","dy":7,"e":"y","fs":"abc","i128":5,"ip":"1.2.3.4","ip6":"::1","ma":{"k":[1,2],"m":[3]},"u":"61f0c404-5cb3-11e7-907b-a6006ad3dba0","u256":12,"v":5}'),
    (2, 1, '{"aj":[],"at":[],"d32":"2000-02-29","dec":-0.5,"dt":"2020-06-15 12:00:00","dy":"str","e":"x","fs":"x\\\\"z","i128":-170141183460469231731687303715884105728,"ip":"255.255.255.255","ip6":"2001:db8::1","ma":{"k":[]},"u":"00000000-0000-0000-0000-000000000001","u256":115792089237316195423570985008687907853269984665640564039457584007913129639935,"v":"s"}'),
    (3, 1, '{"aj":[{"k":-5}],"at":[{"a":0,"b":""}],"d32":"2299-12-31","dec":12.34,"dt":"2001-09-09 12:46:40","dy":[1,"a",null],"e":"y","fs":"\\\\u00e9q","i128":9223372036854775808,"ip":"0.0.0.1","ip6":"::ffff:1.2.3.4","ma":{"a":[-1],"b":[0,0]},"u":"ffffffff-ffff-ffff-ffff-ffffffffffff","u256":18446744073709551616,"v":-3}'),
    (4, 0, '{"v":null,"dy":null,"dec":0.25,"ma":{},"aj":[{}],"x":{"y":null}}'),
    (5, 0, '{"d32":"1900-01-01","e":"x","i128":-1,"u256":0,"dec":-12.5,"v":"5","dy":1.5,"aj":[{"k":-1,"n":{"m":"deep"}}],"at":[{"a":-1,"b":"q"}],"ma":{"z":[-1]}}');
CREATE TABLE tx_1 (id UInt32, canon UInt8, s String, j_t JSON($X), j_s JSON(max_dynamic_paths = 0), j_v JSON(max_dynamic_types = 1)) ENGINE = Memory;
INSERT INTO tx_1 SELECT id, canon, s, s, s, s FROM tx_0;
CREATE TABLE tx (id UInt32, canon UInt8, s String, j_t JSON($X), j_s JSON(max_dynamic_paths = 0), j_v JSON(max_dynamic_types = 1),
    o_t String, o_s String, o_v String) ENGINE = Memory;
INSERT INTO tx SELECT id, canon, s, j_t, j_s, j_v, if(canon, s, j_t::String), if(canon, s, j_s::String), if(canon, s, j_v::String) FROM tx_1;
SELECT 'tx', count(), countIf(canon AND (JSONExtractRaw(s) != JSONExtractRaw(j_t::String) OR JSONExtractRaw(s) != JSONExtractRaw(j_s::String)
    OR JSONExtractRaw(s) != JSONExtractRaw(j_v::String))) FROM tx;
EOF
{
    for f in JSONType JSONLength JSONExtractString JSONExtractRaw JSONExtractKeys JSONExtractInt JSONExtractFloat; do
        for p in "" "'aj'" "'at'" "'d32'" "'dec'" "'dt'" "'dy'" "'e'" "'fs'" "'i128'" "'ip'" "'ip6'" "'ma'" "'u'" "'u256'" "'v'" "'at', 1, 'b'" \
            "'aj', -1, 'k'" "'ma', 'k', 2" "'ma', 1" "'aj', 1, 'n'" "'dy', 2" "materialize('i128')"; do printf '%s|%s|\n' "$f" "${p:+, $p}"; done
    done
    for ty in Dynamic String "Enum8('a' = 1, 'b' = 2, 'c' = 44)" "FixedString(2)"; do
        for p in "" "'aj'" "'at'" "'dec'" "'dt'" "'dy'" "'e'" "'fs'" "'i128'" "'ip6'" "'ma'" "'u'" "'u256'" "'v'"; do
            printf 'JSONExtract|%s|%s\n' "${p:+, $p}" "$ty"
        done
    done
} | build_queries tx "SETTINGS allow_simdjson = 1" "j_t j_s j_v" "o_t o_s o_v" | $CLICKHOUSE_CLIENT

# A JSON column is read without a JSON parser, so the parser chosen for the String input does not change its results.
$CLICKHOUSE_CLIENT -q "
CREATE TABLE ta (simdjson UInt8, id UInt32, r String) ENGINE = Memory;
INSERT INTO ta SELECT 0, id, toString(tuple(JSONExtractRaw(j_dyn), JSONExtractKeys(j_shared), JSONType(j_typed, 'a'), JSONExtract(j_dyn, 'Dynamic'),
    JSONExtractFloat(j_shared, 'f'), JSONExtractString(j_dyn, 'big'), JSONExtractKeysAndValuesRaw(j_typed, 'a'))) FROM t SETTINGS allow_simdjson = 0;
INSERT INTO ta SELECT 1, id, toString(tuple(JSONExtractRaw(j_dyn), JSONExtractKeys(j_shared), JSONType(j_typed, 'a'), JSONExtract(j_dyn, 'Dynamic'),
    JSONExtractFloat(j_shared, 'f'), JSONExtractString(j_dyn, 'big'), JSONExtractKeysAndValuesRaw(j_typed, 'a'))) FROM t SETTINGS allow_simdjson = 1;
SELECT '-- allow_simdjson: rows, rows with different results';
SELECT count(), countIf(x.r != y.r) FROM ta AS x INNER JOIN ta AS y ON x.id = y.id AND x.simdjson = 0 AND y.simdjson = 1;
"

$CLICKHOUSE_CLIENT -q "
SELECT '-- comparisons, calls, distinct String results, mismatches';
SELECT tbl, count(), uniqExact(call), uniqExact(e), countIf(r != e) FROM res GROUP BY tbl ORDER BY tbl;
SELECT '-- mismatches';
SELECT tbl, call, id, r, e FROM res WHERE r != e ORDER BY ALL FORMAT TSVRaw;
"

# A constant JSON document with non-constant keys is not copied for each row (256 copies go over the memory limit).
$CLICKHOUSE_CLIENT -q "
SELECT '-- constant JSON argument';
WITH concat('{\"a\":7,\"d\":[1,2,3],\"pad\":\"', repeat('x', 1000000), '\"}') AS s, s::JSON AS j
SELECT count(), countIf(JSONExtractInt(j, materialize(['a', 'd', 'zz'][number % 3 + 1])) != JSONExtractInt(s, materialize(['a', 'd', 'zz'][number % 3 + 1]))),
    countIf(JSONExtractInt(j, 'd', materialize(number % 5)) != JSONExtractInt(s, 'd', materialize(number % 5))),
    sum(JSONExtractInt(j, 'd', materialize(number % 5)))
FROM numbers(256) SETTINGS max_execution_time = 10, max_memory_usage = '100M';
"

# No call writes the row or a value as JSON text, so with a 5 MB value in the row each call stays under a memory limit that the
# text of the row goes over. A path of plain constant keys reads the subcolumn of the path; a String value is copied only
# where it is the result.
$CLICKHOUSE_CLIENT -q "
SELECT '-- a call does not write the row';
CREATE TABLE tm (j JSON, jt JSON(pad String), jl JSON(pad LowCardinality(String))) ENGINE = Memory;
INSERT INTO tm SELECT s, s, s FROM (SELECT concat('{\"a\":7,\"pad\":\"', repeat(repeat('x', 1000000), 5), '\"}') AS s);
SELECT JSONExtractInt(j, 'a'), JSONHas(j, 'a'), JSONExtractRaw(j, 'a'), JSONExtract(j, 'a', 'Nullable(Int64)')
FROM tm SETTINGS max_memory_usage = '20M';
SELECT JSONHas(j, 'pad'), length(JSONExtractString(jt, 'pad')), length(JSONExtract(jt, 'pad', 'String'))
FROM tm SETTINGS max_memory_usage = '20M';
SELECT JSONHas(jt, 'pad'), length(JSONExtractString(jt, 'pad')), length(JSONExtract(jt, 'pad', 'String'))
FROM tm SETTINGS type_json_skip_null_typed_paths = 1, max_memory_usage = '20M';
SELECT length(JSONExtractString(jl, 'pad')), length(JSONExtract(jl, 'pad', 'String')) FROM tm SETTINGS max_memory_usage = '20M';
SELECT JSONExtractIntCaseInsensitive(j, 'A'), JSONExtractIntCaseInsensitive(j, 'zz'), JSONLength(j), length(JSONExtractKeys(j)), isValidJSON(j),
    JSONType(j, materialize('pad')), JSONHas(j, materialize('pad'))
FROM tm SETTINGS max_memory_usage = '20M';
SELECT length(JSONExtractString(j, 'pad')) FROM tm SETTINGS max_memory_usage = '20M';
SELECT length(JSONExtractString(j, materialize('pad'))) FROM tm SETTINGS max_memory_usage = '20M';
CREATE TABLE tms (j JSON(max_dynamic_paths = 0), jd JSON) ENGINE = Memory;
INSERT INTO tms SELECT s, s FROM (SELECT concat('{\"a\":7,\"o\":{\"pad\":\"', repeat(repeat('x', 1000000), 10), '\"}}') AS s);
SELECT JSONHas(j, 'o'), JSONHas(j, 'o', 'pad'), JSONHas(j, 'o', 'zz'), JSONHas(j, 'o', 'pad', 'x'), JSONHas(j, materialize('o')),
    JSONHas(jd, 'o'), JSONHas(jd, 'o', 'pad', 'x')
FROM tms SETTINGS max_memory_usage = '20M';
"

# 500 constant keys of 200 characters: the peak memory of a call does not grow with the square of their total length.
KEY="'$(printf 'a%.0s' {1..200})'"
KEYS="$(printf "$KEY, %.0s" {1..499})$KEY"
for f in JSONHas JSONExtractInt; do
    $CLICKHOUSE_CLIENT --log_comment "05873_keys_$f" <<< "SELECT $f(j, $KEYS) FROM (SELECT materialize('{}'::JSON) AS j) SETTINGS log_queries = 1"
done
$CLICKHOUSE_CLIENT -q "
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, memory_usage < 20000000 FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment LIKE '05873_keys_%' AND type = 'QueryFinish' ORDER BY log_comment;
"

# A typed, a dynamic and a shared data path with the same `DateTime`, written in one session time zone and read in another:
# the text is in the server time zone, the date time read back is the stored one, and the index agrees with a full scan.
$CLICKHOUSE_CLIENT -q "
SELECT '-- session_timezone';
CREATE TABLE tz (id UInt32, j JSON(ts DateTime, ts64 DateTime64(3)), js JSON(max_dynamic_paths = 0),
    INDEX idx JSONExtractString(j, 'd') TYPE set(0) GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tz SELECT number, CAST(m, 'JSON(ts DateTime, ts64 DateTime64(3))'), CAST(m, 'JSON(max_dynamic_paths = 0)')
FROM (SELECT number, map('ts', toDateTime(1577836800 + number), 'ts64', toDateTime(1577836800 + number), 'd', toDateTime(1577836800 + number)) AS m
    FROM numbers(10)) SETTINGS session_timezone = 'America/New_York';
WITH toDateTime(1577836805) AS t, toString(t, serverTimezone()) AS v
SELECT JSONExtractString(j, 'ts') = v, JSONExtractString(j, 'd') = v, JSONExtractString(js, materialize('d')) = v,
    JSONExtractRaw(j, 'ts64') = concat('\"', toString(toDateTime64(t, 3), serverTimezone()), '\"'),
    JSONExtract(j, 'ts', 'DateTime') = t, JSONExtract(j, 'd', 'DateTime') = t, JSONExtract(js, 'd', 'DateTime') = t,
    JSONExtract(j, 'ts64', 'DateTime64(3)') = t, JSONExtract(js, 'd', 'Nullable(DateTime64(3))') = t, JSONExtract(j, 'd', 'Dynamic')::DateTime = t
FROM tz WHERE id = 5 SETTINGS session_timezone = 'Asia/Kathmandu';
SELECT count() FROM tz WHERE JSONExtractString(j, 'd') = toString(toDateTime(1577836805), serverTimezone())
SETTINGS session_timezone = 'Asia/Kathmandu', use_skip_indexes = 1, force_data_skipping_indices = 'idx', use_query_condition_cache = 0;
SELECT count() FROM tz WHERE JSONExtractString(j, 'd') = toString(toDateTime(1577836805), serverTimezone())
SETTINGS session_timezone = 'Asia/Kathmandu', use_skip_indexes = 0, use_query_condition_cache = 0;
"

# A stored string, a date and a date time with a time zone in its type are read as a date time in `session_timezone`, as in the
# `String` input: typed, dynamic and shared data paths, also inferred as `Dynamic` and inside a `Tuple`.
$CLICKHOUSE_CLIENT -q "
SELECT '-- session_timezone, read';
CREATE TABLE tz_read (j JSON(s String, d Date, k DateTime('Asia/Tokyo')), js JSON(max_dynamic_paths = 0)) ENGINE = Memory;
INSERT INTO tz_read SELECT j, j FROM (SELECT '{\"s\":\"2020-01-01 00:00:00\",\"x\":\"2020-06-15 12:34:56.789\",\"d\":\"2020-01-01\",\"k\":\"2020-01-01 00:00:00\"}'::JSON(s String, d Date, k DateTime('Asia/Tokyo')) AS j)
SETTINGS input_format_try_infer_dates = 0, input_format_try_infer_datetimes = 0;
SELECT toUnixTimestamp(JSONExtract(j, 's', 'DateTime')), JSONExtract(j, 's', 'DateTime') = JSONExtract(j::String, 's', 'DateTime'),
    JSONExtract(js, 's', 'DateTime64(3)') = JSONExtract(js::String, 's', 'DateTime64(3)'),
    JSONExtract(j, 'x', 'Nullable(DateTime64(3))') = JSONExtract(j::String, 'x', 'Nullable(DateTime64(3))'),
    JSONExtract(js, 'd', 'DateTime') = JSONExtract(js::String, 'd', 'DateTime'),
    JSONExtract(j, 'k', 'DateTime') = JSONExtract(j::String, 'k', 'DateTime'),
    JSONExtract(js, 'k', 'DateTime64(3)') = JSONExtract(js::String, 'k', 'DateTime64(3)'),
    toString(JSONExtract(j, 's', 'Dynamic')) = toString(JSONExtract(j::String, 's', 'Dynamic')),
    JSONExtract(js, 'x', 'Dynamic')::DateTime64(3) = JSONExtract(js::String, 'x', 'Dynamic')::DateTime64(3),
    JSONExtract(j, 'Tuple(s DateTime, d DateTime)') = JSONExtract(j::String, 'Tuple(s DateTime, d DateTime)')
FROM tz_read SETTINGS session_timezone = 'Asia/Kathmandu';
"

# Numbers of all magnitudes in typed `Float64`, `Float32` and `Decimal` paths and in the shared data: the type of a value and its
# conversions to the integers, decimals and date times equal those of its text. Per path: rows, mismatching calls.
$CLICKHOUSE_CLIENT <<'EOF'
SELECT '-- numbers';
CREATE TABLE tnum_0 (x Float64, d Decimal(38, 10)) ENGINE = Memory;
INSERT INTO tnum_0 SELECT x, toDecimal128(sipHash64(number, 3) % 10000000000000000000, 10) * if(number % 2 = 0, -1, 1)
    / toDecimal128(exp10(sipHash64(number, 4) % 19), 0)
FROM (SELECT number, multiIf(
    number % 6 = 0, reinterpretAsFloat64(sipHash64(number)),
    number % 6 = 1, toFloat64(sipHash64(number, 1) % 100000000000000000) / exp10(toInt32(sipHash64(number, 2) % 40)) * if(number % 3 = 0, -1, 1),
    number % 6 = 2, toFloat64(sipHash64(number, 5) % 100000) / 100 * exp10(toInt32(sipHash64(number, 6) % 30) - 5),
    number % 6 = 3, toFloat64(reinterpretAsFloat32(toUInt32(sipHash64(number, 7) % 4294967296))),
    number % 6 = 4, toFloat64(1577836800 + sipHash64(number, 8) % 3000000000) + (sipHash64(number, 9) % 1000) / 1000,
    exp10(toInt32(sipHash64(number, 10) % 90) - 45) * if(number % 2 = 0, -1, 1)) AS x
    FROM numbers(10000))
WHERE isFinite(x);
INSERT INTO tnum_0 SELECT arrayJoin([0., -0., 0.58, -0.5, -1.5, 16777217., 1e20, 999999999999999900000., 1e21, 9223372036854775807.,
    -9223372036854775808., 18446744073709551615., 4294967295.5, 4294967296., 1703363853.9999999, 1e38, 1e39, -1e39, 5e-324,
    1.7976931348623157e308]), 0;
CREATE TABLE tnum (j JSON(f Float64, g Float32, d Decimal(38, 10)), js JSON(max_dynamic_paths = 0), o String, os String) ENGINE = Memory;
INSERT INTO tnum SELECT j, j, j::String, j::JSON(max_dynamic_paths = 0)::String
FROM (SELECT CAST(tuple(x, if(isFinite(toFloat32(x)), toFloat32(x), 0), d), 'Tuple(f Float64, g Float32, d Decimal(38, 10))')::JSON(f Float64, g Float32, d Decimal(38, 10)) AS j FROM tnum_0);
SELECT p, count(),
    countIf(JSONType(j, p) != JSONType(o, p)) + countIf(JSONType(js, p) != JSONType(os, p))
    + countIf(JSONExtractRaw(j, p) != JSONExtractRaw(o, p)) + countIf(JSONExtractRaw(js, p) != JSONExtractRaw(os, p))
    + countIf(JSONExtractInt(j, p) != JSONExtractInt(o, p)) + countIf(JSONExtractUInt(js, p) != JSONExtractUInt(os, p))
    + countIf(JSONExtract(j, p, 'Decimal(9, 4)') != JSONExtract(o, p, 'Decimal(9, 4)'))
    + countIf(JSONExtract(js, p, 'Decimal(18, 2)') != JSONExtract(os, p, 'Decimal(18, 2)'))
    + countIf(JSONExtract(j, p, 'Nullable(Decimal(38, 10))') IS DISTINCT FROM JSONExtract(o, p, 'Nullable(Decimal(38, 10))'))
    + countIf(JSONExtract(j, p, 'Decimal(76, 40)') != JSONExtract(o, p, 'Decimal(76, 40)'))
    + countIf(JSONExtract(j, p, 'DateTime(\'UTC\')') != JSONExtract(o, p, 'DateTime(\'UTC\')'))
    + countIf(JSONExtract(js, p, 'DateTime64(3, \'UTC\')') != JSONExtract(os, p, 'DateTime64(3, \'UTC\')'))
    + countIf(JSONExtract(j, p, 'Nullable(DateTime64(9, \'UTC\'))') IS DISTINCT FROM JSONExtract(o, p, 'Nullable(DateTime64(9, \'UTC\'))'))
FROM tnum ARRAY JOIN ['f', 'g', 'd'] AS p GROUP BY p ORDER BY p;
SELECT '-- numbers, date_time_overflow_behavior = throw';
SELECT p, count(), countIf(JSONExtract(j, p, 'Nullable(DateTime(\'UTC\'))') IS DISTINCT FROM JSONExtract(o, p, 'Nullable(DateTime(\'UTC\'))'))
FROM tnum ARRAY JOIN ['f', 'g', 'd'] AS p GROUP BY p ORDER BY p SETTINGS date_time_overflow_behavior = 'throw';
EOF

# An integer beyond 64 bits is the string of its digits for the String input, and converts to a float (rounded once, or from its
# first 19 digits with `precise_float_parsing = 0`), an integer or a decimal as those digits do: random magnitudes, the ties of
# float rounding and their neighbours, powers of ten and their neighbours, the extremes of the types. Per setting: calls, mismatches.
CMP=" + countIf(JSONExtractFloat(j, p) != JSONExtractFloat(o, p)) + countIf(JSONExtractUInt(js, p) != JSONExtractUInt(os, p))"
for ty in Float32 Float64 Int64 UInt64 Int128 UInt128 Int256 UInt256 Int512 UInt512 "Decimal(38, 0)" "Decimal(76, 10)" "Decimal(153, 0)" \
    "Nullable(Decimal(18, 2))"; do
    CMP+=" + countIf(toString(JSONExtract(j, p, '$ty')) != toString(JSONExtract(o, p, '$ty')))"
    CMP+=" + countIf(toString(JSONExtract(js, p, '$ty')) != toString(JSONExtract(os, p, '$ty')))"
done
# Nor an IP address, and a `UUID` only when there are 32 of them; an `Enum` reads the name that is its text.
ID=""
for ty in UUID "LowCardinality(Nullable(UUID))" IPv4 "Nullable(IPv6)" \
    "Enum8(\\'100000000000000000000000000000001\\' = 1, \\'-57896044618658097711785492504343953926634992332820282019728792003956564819968\\' = 2, \\'x\\' = 3)"; do
    ID+=" + countIf(toString(JSONExtract(j, p, '$ty')) != toString(JSONExtract(o, p, '$ty')))"
    ID+=" + countIf(toString(JSONExtract(js, p, '$ty')) != toString(JSONExtract(os, p, '$ty')))"
done
# The digits of such an integer are no date and no time.
DT=""
for ty in DateTime "DateTime64(3)" "Nullable(DateTime64(9))" Date Date32 Time "Time64(3)"; do
    DT+=" + countIf(toString(JSONExtract(j, p, '$ty')) != toString(JSONExtract(o, p, '$ty')))"
    DT+=" + countIf(toString(JSONExtract(js, p, '$ty')) != toString(JSONExtract(os, p, '$ty')))"
done
$CLICKHOUSE_CLIENT <<EOF
SELECT '-- integers beyond 64 bits';
CREATE TABLE tbig_0 (u UInt256, i Int256, i128 Int128, f Float64, e Decimal(76, 0)) ENGINE = Memory;
INSERT INTO tbig_0 WITH bitOr(bitOr(bitShiftLeft(toUInt256(sipHash64(number, 1)), 192), bitShiftLeft(toUInt256(sipHash64(number, 2)), 128)),
    bitOr(bitShiftLeft(toUInt256(sipHash64(number, 3)), 64), toUInt256(sipHash64(number, 4)))) AS r,
    bitShiftRight(reinterpretAsInt256(reinterpretAsString(r)), number % 193) AS s
SELECT bitShiftRight(r, number % 193), s, toInt128(bitShiftRight(s, 128)), toFloat64(toInt128(bitShiftRight(s, 128 + number % 59))),
    toDecimal256(s % toInt256('1' || repeat('0', 76)), 0)
FROM numbers(2000);
INSERT INTO tbig_0 (u, i, i128) SELECT v, -toInt256(bitShiftRight(v, 1)), -toInt128(bitShiftRight(v, 129))
FROM (SELECT arrayJoin([base - 1, base, base + 1, base + bitShiftLeft(toUInt256(2), k)]) AS v
    FROM (SELECT 11 + number % 190 AS k, bitShiftLeft(toUInt256(if(number % 2 = 0, 9007199254740993, 16777217)), k) AS base FROM numbers(380)));
INSERT INTO tbig_0 (u, i) SELECT x, if(k <= 76, -toInt256(x), 0)
FROM (SELECT k, arrayJoin([p - 1, p, p + 1]) AS x FROM (SELECT 19 + number AS k, toUInt256('1' || repeat('0', k)) AS p FROM numbers(59)));
INSERT INTO tbig_0 (u, i, i128) VALUES
    ('115792089237316195423570985008687907853269984665640564039457584007913129639935', '-57896044618658097711785492504343953926634992332820282019728792003956564819968', '-170141183460469231731687303715884105728'),
    (0, '57896044618658097711785492504343953926634992332820282019728792003956564819967', '170141183460469231731687303715884105727');
CREATE TABLE tbig (j JSON(u UInt256, i Int256, i128 Int128, f Float64, e Decimal(76, 0)), js JSON(max_dynamic_paths = 0), o String, os String) ENGINE = Memory;
INSERT INTO tbig SELECT j, j, j::String, j::JSON(max_dynamic_paths = 0)::String FROM (SELECT CAST(tuple(u, i, i128, f, e),
    'Tuple(u UInt256, i Int256, i128 Int128, f Float64, e Decimal(76, 0))')::JSON(u UInt256, i Int256, i128 Int128, f Float64, e Decimal(76, 0)) AS j FROM tbig_0);
SELECT 'strings', countIf(JSONType(o, p) = 'String'), countIf(JSONType(js, p) != JSONType(os, p)) FROM tbig ARRAY JOIN ['u', 'i', 'i128', 'f', 'e'] AS p;
SELECT 'precise_float_parsing = 1', count() * 30, 0 $CMP FROM tbig ARRAY JOIN ['u', 'i', 'i128', 'f', 'e'] AS p SETTINGS precise_float_parsing = 1;
SELECT 'precise_float_parsing = 0', count() * 30, 0 $CMP FROM tbig ARRAY JOIN ['u', 'i', 'i128', 'f', 'e'] AS p SETTINGS precise_float_parsing = 0;
SELECT 'date_time_input_format = basic', count() * 14, 0 $DT FROM tbig ARRAY JOIN ['u', 'i', 'i128', 'f', 'e'] AS p SETTINGS date_time_input_format = 'basic';
SELECT 'date_time_input_format = best_effort', count() * 14, 0 $DT FROM tbig ARRAY JOIN ['u', 'i', 'i128', 'f', 'e'] AS p
SETTINGS date_time_input_format = 'best_effort', date_time_overflow_behavior = 'throw';
SELECT 'date_time_input_format = best_effort_us', count() * 14, 0 $DT FROM tbig ARRAY JOIN ['u', 'i', 'i128', 'f', 'e'] AS p
SETTINGS date_time_input_format = 'best_effort_us', date_time_overflow_behavior = 'saturate';
SELECT 'as UUID, IP address and Enum: calls, UUIDs, Enum names, mismatches', count() * 10, countIf(JSONExtract(j, p, 'UUID') != toUUIDOrZero('')),
    countIf(JSONExtract(j, p, 'Enum8(\'x\' = 1, \'100000000000000000000000000000001\' = 3)') = 3), 0 $ID FROM tbig ARRAY JOIN ['u', 'i', 'i128', 'f', 'e'] AS p;
EOF

# Stored 512-bit integers and decimals of up to 153 digits, also inside `Array`, `Tuple`, `Nullable` and `Variant`: random magnitudes,
# the ties of float rounding, powers of ten and their neighbours, the extremes of the types. Per setting: calls, mismatches.
S="u UInt512, i Int512, e Decimal(153, 0), d Decimal(153, 50), s Decimal(100, 99), f Decimal(153, 150), a Array(Int512),
    n Nullable(UInt512), v Variant(Int512, String), t Tuple(x UInt512, y Decimal(153, 3))"
CMP=""
for ty in Float32 Float64 Int64 Int256 Int512 UInt512 "Decimal(76, 10)" "Decimal(153, 0)" "Decimal(153, 20)" "Nullable(Decimal(18, 2))" String Dynamic; do
    CMP+=" + countIf(toString(JSONExtract(j, p, '$ty')) != toString(JSONExtract(o, p, '$ty')))"
done
for f in JSONType JSONExtractRaw JSONExtractString JSONExtractFloat JSONExtractInt JSONExtractUInt; do
    CMP+=" + countIf(toString($f(j, p)) != toString($f(o, p)))"
done
$CLICKHOUSE_CLIENT <<EOF
SELECT '-- 512-bit numbers';
CREATE TABLE t512_0 (u UInt512, i Int512, e Decimal(153, 0), d Decimal(153, 50), s Decimal(100, 99), f Decimal(153, 150)) ENGINE = Memory;
INSERT INTO t512_0 WITH reinterpretAsUInt512(concat(sipHash128(number, 1), sipHash128(number, 2), sipHash128(number, 3), sipHash128(number, 4))) AS r,
    bitShiftRight(reinterpretAsInt512(reinterpretAsString(r)), number % 449) AS x
SELECT bitShiftRight(r, number % 449), x, CAST(toString(x % toInt512('1' || repeat('0', 153))) AS Decimal(153, 0)),
    CAST(concat(toString(x % toInt512('1' || repeat('0', 103 - number % 103))), '.',
        leftPad(toString(bitShiftRight(r, 200 + number % 300) % toUInt512('1' || repeat('0', 50))), 50, '0')) AS Decimal(153, 50)),
    CAST(concat(if(number % 2 = 0, '-', ''), toString(number % 10), '.',
        leftPad(toString(bitShiftRight(r, number % 300) % toUInt512('1' || repeat('0', 99))), 99, '0')) AS Decimal(100, 99)),
    CAST(concat(toString(x % 1000), '.', leftPad(toString(r % toUInt512('1' || repeat('0', 150))), 150, '0')) AS Decimal(153, 150))
FROM numbers(500);
INSERT INTO t512_0 (u, i) SELECT v, -toInt512(bitShiftRight(v, 1))
FROM (SELECT arrayJoin([base - 1, base, base + 1]) AS v
    FROM (SELECT bitShiftLeft(toUInt512(if(number % 2 = 0, 9007199254740993, 16777217)), 1 + number * 3) AS base FROM numbers(150)));
INSERT INTO t512_0 (u, i, e) SELECT x, -toInt512(x), if(k < 153, CAST(toString(x) AS Decimal(153, 0)), 0)
FROM (SELECT k, arrayJoin([p - 1, p, p + 1]) AS x FROM (SELECT 1 + number AS k, toUInt512('1' || repeat('0', k)) AS p FROM numbers(153)));
INSERT INTO t512_0 (u, i, d, s) VALUES
    ('13407807929942597099574024998205846127479365820592393377723561443721764030073546976801874298166903427690031858186486050853753882811946569946433649006084095',
     '-6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042048', 1.5, 0.1),
    (0, '6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042047',
     0.000000001, -0.000000000000000000000000000000000000001);
CREATE TABLE t512 (j JSON($S), o String) ENGINE = Memory;
INSERT INTO t512 SELECT j, j::String FROM (SELECT CAST(tuple(u, i, e, d, s, f, [i, -i, toInt512(u % 1000)], if(rowNumberInAllBlocks() % 3 = 0, NULL, u),
    if(rowNumberInAllBlocks() % 2 = 0, i::Variant(Int512, String), toString(u)::Variant(Int512, String)), tuple(u, CAST(d AS Decimal(153, 3)))),
    'Tuple($S)')::JSON($S) AS j FROM t512_0);
SELECT 'precise_float_parsing = 1', count() * 18, 0 $CMP FROM t512 ARRAY JOIN ['u', 'i', 'e', 'd', 's', 'f', 'a', 'n', 'v', 't'] AS p SETTINGS precise_float_parsing = 1;
SELECT 'precise_float_parsing = 0', count() * 18, 0 $CMP FROM t512 ARRAY JOIN ['u', 'i', 'e', 'd', 's', 'f', 'a', 'n', 'v', 't'] AS p SETTINGS precise_float_parsing = 0;
SELECT 'nested and root', count() * 7, countIf(toString(JSONExtract(j, 'a', -1, 'Int512')) != toString(JSONExtract(o, 'a', -1, 'Int512')))
    + countIf(JSONExtractRaw(j, 'a', 1) != JSONExtractRaw(o, 'a', 1)) + countIf(JSONExtractFloat(j, 't', 'y') != JSONExtractFloat(o, 't', 'y'))
    + countIf(toString(JSONExtract(j, 't', 'x', 'Decimal(153, 0)')) != toString(JSONExtract(o, 't', 'x', 'Decimal(153, 0)')))
    + countIf(JSONExtractRaw(j) != JSONExtractRaw(o)) + countIf(toString(JSONExtract(j, 'Map(String, Float64)')) != toString(JSONExtract(o, 'Map(String, Float64)')))
    + countIf(JSONExtractKeysAndValuesRaw(j) != JSONExtractKeysAndValuesRaw(o)) FROM t512;
EOF

# A stored date, time, `UUID`, IP address or `Enum` read as its own type is its value as its text reads, also in another time zone:
# the date times around changes of the UTC offset (a repeated hour reads as its first occurrence), before 1970 and at the ends of
# the range. Per setting: calls, mismatches.
S="a DateTime, b DateTime('America/New_York'), c DateTime('Australia/Lord_Howe'), d DateTime64(3), e DateTime64(3, 'America/New_York'), f Date,
    g Date32, h Time, i Time64(3), k DateTime64(9, 'UTC'), u UUID, q IPv4, r IPv6, n Enum8('a' = 1, '12' = 2)"
S_QUOTED=${S//\'/\\\'}
CMP=""
for x in "a DateTime" "b DateTime(\\'UTC\\')" "c DateTime(\\'America/New_York\\')" "a Nullable(DateTime(\\'Australia/Lord_Howe\\'))" "b DateTime" \
    "c Dynamic" "d DateTime64(3)" "e DateTime64(3, \\'UTC\\')" "e Nullable(DateTime64(3, \\'America/New_York\\'))" "f Date" "g Date32" \
    "h Time" "i Time64(3)" "k DateTime64(9, \\'America/New_York\\')" "k DateTime64(9, \\'Asia/Tokyo\\')" "k Nullable(DateTime64(9))" \
    "u UUID" "u LowCardinality(UUID)" "q IPv4" "r IPv6" "n Enum8(\\'a\\' = 1, \\'12\\' = 2)" "n String" "n Int64"; do
    CMP+=" + countIf(toString(JSONExtract(j, '${x%% *}', '${x#* }')) != toString(JSONExtract(o, '${x%% *}', '${x#* }')))"
    CMP+=" + countIf(toString(JSONExtract(js, '${x%% *}', '${x#* }')) != toString(JSONExtract(os, '${x%% *}', '${x#* }')))"
done
$CLICKHOUSE_CLIENT <<EOF
SELECT '-- stored values as their own type';
CREATE TABLE tst_0 (v Int64) ENGINE = Memory;
INSERT INTO tst_0 SELECT arrayJoin(range(t - 3600, t + 3660, 60))
FROM (SELECT arrayJoin([1583650800, 1604210400, 1586012400, 1601739000, -5767200, -21488400]) AS t);
INSERT INTO tst_0 VALUES (0), (1), (59), (60), (4294967235), (4294967295);
CREATE TABLE tst (j JSON($S), js JSON(max_dynamic_paths = 0), o String, os String) ENGINE = Memory;
INSERT INTO tst SELECT j, j, j::String, j::JSON(max_dynamic_paths = 0)::String FROM (SELECT CAST(tuple(toDateTime(greatest(v, 0)), toDateTime(greatest(v, 0)),
    toDateTime(greatest(v, 0)), fromUnixTimestamp64Milli(v * 1000 - v % 3 * 500), fromUnixTimestamp64Milli(v * 1000 + 999),
    toDate(intDiv(greatest(v, 0), 86400) % 65536), toDate32(intDiv(v, 3600)), toTime(v % 3600000), toTime64(v * 1000 % 3600000000 - 1, 3),
    fromUnixTimestamp64Nano(multiIf(v = 4294967295, 9223372036854775807, v = 4294967235, -2208988800000000000, v * 1000000000 + 123456789), 'UTC'),
    reinterpretAsUUID(reinterpretAsFixedString(sipHash128(v))), toIPv4(toUInt32(sipHash64(v))), toIPv6(IPv6NumToString(reinterpretAsFixedString(sipHash128(v, 1)))),
    1 + v % 2), 'Tuple($S_QUOTED)')::JSON($S) AS j FROM tst_0);
SELECT 'basic, saturate', count() * 46, 0 $CMP FROM tst SETTINGS date_time_input_format = 'basic', date_time_overflow_behavior = 'saturate';
SELECT 'best_effort, throw', count() * 46, 0 $CMP FROM tst SETTINGS date_time_input_format = 'best_effort', date_time_overflow_behavior = 'throw';
SELECT 'best_effort_us, ignore', count() * 46, 0 $CMP FROM tst SETTINGS date_time_input_format = 'best_effort_us', date_time_overflow_behavior = 'ignore';
EOF

# A JSON number can store a `Time64` beyond 999:59:59 and a `DateTime64` before the year 1, whose text is clamped or in the
# year 0: such a value reads as its text. The values are compared exactly, not as their clamped text. Per setting: calls, mismatches.
CMP=""
for x in "t Time64(3)" "t Nullable(Time64(3))" "t Time64(0)" "a Array(Time64(0))" "d DateTime64(3, \\'Asia/Tokyo\\')" "d DateTime64(3)" \
    "d Nullable(DateTime64(3, \\'UTC\\'))" "e DateTime64(0, \\'UTC\\')" "n DateTime64(0, \\'America/Los_Angeles\\')" "n Nullable(DateTime64(0))"; do
    case "${x#* }" in
        Array*) e="arrayMap(v -> CAST(v AS Decimal64(3)), JSONExtract(j, '${x%% *}', '${x#* }'))" ;;
        *) e="CAST(JSONExtract(j, '${x%% *}', '${x#* }') AS Nullable(Decimal64(3)))" ;;
    esac
    CMP+=" + countIf(toString($e) != toString(${e//(j,/(j::String,}))"
done
$CLICKHOUSE_CLIENT <<EOF
SELECT '-- stored values beyond their text';
CREATE TABLE tsb (j JSON(t Time64(3), a Array(Time64(0)), d DateTime64(3, 'Asia/Tokyo'), e DateTime64(0, 'UTC'), n Nullable(DateTime64(0, 'America/Los_Angeles'))))
    ENGINE = Memory;
INSERT INTO tsb SELECT s FROM (SELECT format('{{"t":{0},"a":[{0}],"d":{1},"e":{1},"n":{1}}}', t, d) AS s
    FROM (SELECT arrayJoin(['4000000', '-4000000', '3600000.5', '-3600000.5', '3599999.999', '900000000', '0.5']) AS t)
    ARRAY JOIN ['-99999999999', '-62167219200.25', '-62151000000', '-62135596801', '-62135596800', '-62135546400', '-30610224000', '0'] AS d);
SELECT 'basic', count() * 10, 0 $CMP FROM tsb SETTINGS date_time_input_format = 'basic';
SELECT 'best_effort', count() * 10, 0 $CMP FROM tsb SETTINGS date_time_input_format = 'best_effort';
EOF

# Prints each call on the JSON document, then on the same document as String (and with a third column: as `j::String`).
examples()
{
    local doc=$1 call list=""
    shift
    for call in "$@"; do
        sql_quote "$call"
        list+=", ($REPLY, toString(${call}), toString(${call/(j/(s}))"
    done
    echo "SELECT x.1, x.2, x.3 FROM (WITH '$doc' AS s, s::JSON AS j SELECT [${list#, }] AS xs) ARRAY JOIN xs AS x FORMAT TSVRaw;"
}

{
    echo "SELECT '-- examples: the call, on JSON, on String';"
    examples '{"a":{"b":"x","c":1},"d":[1,2],"s":"hi"}' "JSONLength(j)" "JSONLength(j, 'a')" "JSONType(j, 'a')" "JSONType(j, 'd')" \
        "JSONExtractKeys(j)" "JSONExtractKeysAndValuesRaw(j)" "JSONExtractStringCaseInsensitive(j, 'S')" "JSONExtractRawCaseInsensitive(j, 'A')" \
        "isValidJSON(j)" "JSONExtractKeys(j, 'a')" "JSONExtractKeysCaseInsensitive(j, 'A')" "JSONExtractArrayRaw(j, 'd')" \
        "JSONExtract(j, 'd', 'Array(Int64)')" "JSONExtractKeysAndValues(j, 'a', 'String')" "JSONKey(j, 1)" "JSONHas(j, 'd', 1)" \
        "JSONExtractInt(j, 'd', 1)"
    echo "SELECT '-- https://github.com/ClickHouse/ClickHouse/issues/102079';"
    examples '{"x": {"a": 5, "b": 7, "c": 11}}' "JSONExtractKeysAndValues(j, 'x', 'Int8')"
    examples '{"a": "hello", "b": [-100, 200.0, 300]}' "JSONExtract(j, 'Tuple(String, Array(Float64))')" "JSONExtractKeys(j)"
    echo "SELECT '-- value extraction';"
    examples '{"f":1.5,"t":true,"str":"hi","o":{"n":5,"m":6}}' "JSONExtractInt(j, 'f')" "JSONExtractFloat(j, 't')" \
        "JSONExtract(j, 'str', 'LowCardinality(String)')" "JSONExtract(j, 'missing', 'Enum8(\\'x\\' = 1, \\'hi\\' = 2)')" \
        "JSONExtract(j, 'o', 'Tuple(n UInt8, m UInt8)')"
    echo "SELECT '-- what the JSON type itself normalizes: the call, on JSON, on j::String, on the source document';"
    echo "WITH '{\"z\":null,\"o\":{},\"b\":1,\"a\":{\"c\":2},\"a.b\":3}' AS s, s::JSON AS j SELECT j::String;"
    for call in "JSONHas(j, 'z')" "JSONHas(j, 'o')" "JSONExtractKeys(j)" "JSONExtractInt(j, 'a.b')" "JSONExtractInt(j, 'a', 'b')"; do
        sql_quote "$call"
        echo "WITH '{\"z\":null,\"o\":{},\"b\":1,\"a\":{\"c\":2},\"a.b\":3}' AS s, s::JSON AS j
            SELECT $REPLY, toString($call), toString(${call/(j/(j::String}), toString(${call/(j/(s}) FORMAT TSVRaw;"
    done
} | $CLICKHOUSE_CLIENT
