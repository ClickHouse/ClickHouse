#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The compiled code of the arithmetic, comparison and conversion functions gives the same results as the interpreted one
# for different pairs of the types of the arguments: what is compiled is chosen by the types.
#
# A function is compiled only as a part of an expression with another compilable function, so the arguments are
# `least(a, a)` and `greatest(b, b)`, which keep the types and the values, and a conversion is inside `least(e, e)`.
# Every expression is compiled separately, which takes time, so the pairs are a selection and not every pair.

types=(UInt8 UInt16 UInt32 UInt64 Int8 Int16 Int32 Int64 Float32 Float64)

xs="[(0, 0.), (1, -0.), (2, 0.5), (3, -0.5), (7, 1.5), (8, -1.5), (15, 2.5), (31, 3.), (32, 7.25), (63, -7.25), (64, 100.), (100, 255.), \
(127, 256.), (128, 65535.5), (255, 1e9), (256, -1e9), (32767, 1e15), (32768, -1e15), (65535, 1e30), (65536, -1e30), (2147483647, 1e-30), \
(2147483648, nan), (4294967295, inf), (4294967296, -inf), (9223372036854775807, 1.), (-1, -1.), (-2, 2.), (-3, -2.), (-8, 0.1), \
(-64, -0.1), (-128, 33.), (-129, 64.), (-32768, 127.), (-32769, 128.), (-2147483648, -128.), (-2147483649, -129.), \
(-9223372036854775808, 4294967296.)]"
ys="[(0, 0.), (1, 1.), (2, 2.), (3, 3.5), (7, -0.5), (8, 8.), (31, 31.), (63, 63.), (64, 64.), (255, 1e10), (-1, -1.), (-7, nan), \
(2147483648, inf)]"

# The columns `a_T` and `b_T` of every type, `a_N_T` and `b_N_T` of `Nullable`, and `d_32` and `d_64` of `Decimal`.
columns=""
for type in "${types[@]}"
do
    case $type in
        Float*) x="xf"; y="yf" ;;
        *) x="xi"; y="yi" ;;
    esac
    columns+="CAST($x AS $type) AS a_$type, CAST($y AS $type) AS b_$type, "
    columns+="if(xi % 3 = 0, NULL, CAST($x AS $type)) AS a_N_$type, if(yi % 5 = 0, NULL, CAST($y AS $type)) AS b_N_$type, "
done
columns+="CAST((xi % 1000000) / 8 AS Decimal(9, 2)) AS d_32, CAST((xi % 1000000) / 8 AS Decimal(18, 4)) AS d_64"

source="SELECT $columns FROM (SELECT x.1 AS xi, x.2 AS xf, y.1 AS yi, y.2 AS yf FROM (SELECT \
arrayJoin(CAST($xs AS Array(Tuple(Int64, Float64)))) AS x, arrayJoin(CAST($ys AS Array(Tuple(Int64, Float64)))) AS y))"

# A query with the expressions of a binary function for the given pairs of types, `left:right`,
# and for `Nullable` arguments and a constant argument.
function query_of_pairs()
{
    local function=$1
    local settings=$2
    shift 2
    local pair
    echo -n "SELECT '$function', sum(cityHash64(toString(tuple("
    for pair in "$@"
    do
        echo -n "$function(least(a_${pair%:*}, a_${pair%:*}), greatest(b_${pair#*:}, b_${pair#*:})), "
    done
    pair=$1
    echo -n "$function(least(a_N_${pair%:*}, a_N_${pair%:*}), greatest(b_N_${pair#*:}, b_N_${pair#*:})), "
    echo "$function(least(a_${pair%:*}, a_${pair%:*}), 3))))) FROM ($source) $settings;"
}

function queries()
{
    local settings="SETTINGS compile_expressions = $1, min_count_to_compile_expression = 0"
    local function
    local type
    local target
    local target_type
    local targets
    local other_targets
    local pairs

    for function in plus minus multiply divide
    do
        query_of_pairs "$function" "$settings" UInt8:UInt32 Int16:Int64 UInt32:Float64 Int16:UInt8 Float64:Int64 Float32:Float32
    done

    for function in least greatest midpoint
    do
        query_of_pairs "$function" "$settings" UInt8:UInt32 Int16:Int64 UInt32:Float64 Int16:UInt8 Float32:Float32 UInt64:UInt16
    done

    for function in bitAnd bitOr bitXor
    do
        query_of_pairs "$function" "$settings" UInt8:UInt32 Int16:Int64 UInt64:UInt8 Int16:UInt8 Int64:UInt64 UInt32:UInt16
    done

    # A negative number of positions is an error, so the second argument is unsigned.
    for function in bitShiftLeft bitShiftRight bitRotateLeft bitRotateRight
    do
        query_of_pairs "$function" "$settings" UInt8:UInt32 Int16:UInt64 UInt64:UInt8 Int16:UInt8 Int64:UInt16 UInt32:UInt16
    done

    # Every pair of six types for one comparison: the type in which the values are compared depends on both of them.
    pairs=()
    for type in UInt8 UInt64 Int8 Int64 Float32 Float64
    do
        for target in UInt8 UInt64 Int8 Int64 Float32 Float64
        do
            pairs+=("$type:$target")
        done
    done
    query_of_pairs less "$settings" "${pairs[@]}"

    for function in equals notEquals greater lessOrEquals greaterOrEquals isNotDistinctFrom isDistinctFrom
    do
        query_of_pairs "$function" "$settings" UInt8:UInt32 Int16:UInt64 Int64:Float64 Float32:UInt16
    done

    for type in UInt8 Int16 UInt64 Int64 Float32 Float64 N_Int32
    do
        case $type in
            # The conversion of NaN or of an infinity to an integer is an error.
            Float*) targets="Float32 Float64 Bool"; other_targets="Float32 Float64" ;;
            *) targets="UInt8 Int8 UInt32 Int64 Float32 Float64 Bool"; other_targets="UInt16 Int64 Float64" ;;
        esac
        echo -n "SELECT 'conversions of $type', sum(cityHash64(toString(tuple("
        for target in $targets
        do
            # The conversion of NULL to a type that is not `Nullable` is an error.
            case $type in
                N_*) target_type="Nullable($target)" ;;
                *) target_type=$target ;;
            esac
            echo -n "least(CAST(least(a_$type, a_$type) AS $target_type) AS c_$target, c_$target), "
        done
        for target in $other_targets
        do
            echo -n "least(to$target(least(a_$type, a_$type)) AS t_$target, t_$target), "
        done
        echo "0)))) FROM ($source) $settings;"
    done

    for type in d_32 d_64
    do
        echo -n "SELECT 'conversions of $type', sum(cityHash64(toString(tuple("
        for target in Int32 Int64 Float32 Float64 Bool
        do
            echo -n "least(CAST($type AS $target) AS c_$target, c_$target), "
        done
        echo "least(toInt64($type) AS t_Int64, t_Int64), least(toFloat64($type) AS t_Float64, t_Float64))))) FROM ($source) $settings;"
    done
}

queries 1 | $CLICKHOUSE_CLIENT > "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_compiled.tsv"
queries 0 | $CLICKHOUSE_CLIENT > "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_interpreted.tsv"

wc -l < "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_compiled.tsv"
diff "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_compiled.tsv" "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_interpreted.tsv" && echo "The results are the same"

rm -f "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_compiled.tsv" "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_interpreted.tsv"
