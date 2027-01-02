#!/usr/bin/env bash
# Tags: long, no-fasttest, no-msan
# long: ~300 statements; the flaky check runs copies of the test in parallel, and it takes 150-186 s there under ASan
# no-fasttest: uniqTheta requires datasketches
# no-msan: ~300 statements cost ~280 s under MSan; 05899 and 06070 run intersectAggregations under MSan

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

FUNCTIONS="uniqExact uniq uniqTheta groupUniqArray groupBitmap"
COMBINATORS=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.aggregate_function_combinators WHERE NOT is_internal ORDER BY name")

# The finalized value of a state of the function $1, with the values of `groupUniqArray` sorted.
function fin()
{
    if [ "$1" = groupUniqArray ]; then
        echo "arraySort(arrayMap(x -> toString(x), finalizeAggregation($2)))"
    else
        echo "finalizeAggregation($2)"
    fi
}

# The same for a state of `<f>State`: its finalized value is a state of the function $1.
function fin2()
{
    fin "$1" "finalizeAggregation($2)"
}

# 20 rows: `a` and `b` select 12 of them each, 4 in common; `s` is the state of the function $1 for the row.
function rows()
{
    echo "(SELECT number, number < 12 AS a, number >= 8 AS b, s FROM (SELECT number, $1State(number) AS s FROM numbers(20) GROUP BY number))"
}

# A state of the function $1 over the rows that satisfy $3, built with the combinator $2.
function accepted()
{
    case "$2" in
        If) echo "$1IfState(number, $3)" ;;
        Array) echo "$1ArrayState(if($3, [number], []))" ;;
        State) echo "CAST($1StateIf(number, $3) AS AggregateFunction($1State, UInt64))" ;;
        Merge) echo "CAST($1StateIf(number, $3) AS AggregateFunction($1Merge, AggregateFunction($1, UInt64)))" ;;
    esac
}

# A state of the function $1 with the combinator $2, which does not support the intersection.
function rejected()
{
    case "$2" in
        ForEach) echo "$1ForEachState([number])" ;;
        Distinct) echo "$1DistinctState(number)" ;;
        Resample) echo "$1ResampleState(0, 20, 10)(number, number)" ;;
        OrNull) echo "$1OrNullState(number)" ;;
        OrDefault) echo "$1OrDefaultState(number)" ;;
        Map) echo "$1MapState(map(number % 2, number))" ;;
        Tuple) echo "$1TupleState(tuple(number))" ;;
        ArgMin) echo "$1ArgMinState(number, number)" ;;
        ArgMax) echo "$1ArgMaxState(number, number)" ;;
        Sparkbar) echo "$1SparkbarState(10, 0, 19)(number, number)" ;;
        SimpleState) echo "$1ArraySimpleState([number])" ;;
    esac
}

function enum_values()
{
    local separator=""
    for i in $(seq 0 19); do
        echo -n "$separator'e$i' = $((i * $1))"
        separator=", "
    done
}

# One representative per type dispatch path of the functions: label|expression of the values of the rows 0..19.
TYPES=$(cat <<EOF
UInt8|toUInt8(number)
Bool|CAST(number >= 10, 'Bool')
Int8|toInt8(toInt64(number) - 10)
Enum8|CAST(number AS Enum8($(enum_values 1)))
Int16|toInt16(toInt64(number) * 1000 - 10000)
Enum16|CAST(number * 1000 AS Enum16($(enum_values 1000)))
UInt64|number * 1000000000000
Int64|toInt64(number) * toInt64(1000000000000) - toInt64(10000000000000)
UInt128|bitShiftLeft(toUInt128(number), 100)
Int256|toInt256(toInt64(number) - 10)
UInt512|bitShiftLeft(toUInt512(number), 400)
Int512|toInt512(toInt64(number) - 10)
BFloat16|toBFloat16(number / 4)
Float32|toFloat32(number / 4)
Float64|toFloat64(number / 4 - 2)
Decimal64|toDecimal64(number / 4, 4)
Date|toDate(number)
Date32|toDate32(toDate(number))
DateTime|toDateTime(number, 'UTC')
DateTime64|toDateTime64(number, 3, 'UTC')
String|toString(number)
FixedString(4)|toFixedString(toString(number), 4)
UUID|toUUID(concat('00000000-0000-0000-0000-', leftPad(toString(number), 12, '0')))
IPv4|toIPv4(concat('10.0.0.', toString(number)))
IPv6|toIPv6(concat('2001:db8::', toString(number + 1)))
Array(UInt64)|[number, number + 100]
Tuple(UInt64, UInt64)|(number, number * 7)
Tuple(UInt64, String)|(number, toString(number))
Map(String, UInt64)|map(toString(number), number)
Variant(String, UInt64)|if(number % 2 = 0, number::Variant(String, UInt64), toString(number)::Variant(String, UInt64))
Dynamic|CAST(if(number % 2 = 0, number::Variant(String, UInt64), toString(number)::Variant(String, UInt64)) AS Dynamic)
Nullable(UInt64)|if(number % 5 = 3, NULL, number)
Nullable(String)|if(number % 5 = 3, NULL, toString(number))
LowCardinality(String)|toLowCardinality(toString(number))
LowCardinality(Nullable(String))|toLowCardinality(if(number % 5 = 3, NULL, toString(number)))
EOF
)

# The integer types of `groupBitmap`.
INT_TYPES=$(cat <<EOF
UInt8|toUInt8(number)
Int8|toInt8(toInt64(number) - 10)
UInt32|toUInt32(number * 100000000)
Int32|toInt32(toInt64(number) * 100000000 - 1000000000)
UInt64|number * 1000000000000
Int64|toInt64(number) * toInt64(1000000000000) - toInt64(10000000000000)
Nullable(UInt32)|if(number % 5 = 3, NULL, toUInt32(number * 100000000))
LowCardinality(UInt64)|toLowCardinality(number)
EOF
)

# The intersection of the states over the rows `a` and over the rows `b` of the values $3 of the type $2
# must finalize like the state over the rows `a AND b`, through the function $1 itself, `-If` and `-Array`.
function check_type()
{
    local size
    size="($(fin "$1" "intersectAggregations($1StateIf(v, a), $1StateIf(v, b))") AS r)"
    if [ "$1" = groupUniqArray ]; then
        size="length$size"
    fi
    echo "SELECT '$2', '$1', $size, [
        r = $(fin "$1" "$1StateIf(v, a AND b)"),
        $(fin "$1" "intersectAggregations($1IfState(v, a), $1IfState(v, b))") = $(fin "$1" "$1IfState(v, a AND b)"),
        $(fin "$1" "intersectAggregations($1ArrayStateIf([v], a), $1ArrayStateIf([v], b))") = $(fin "$1" "$1ArrayStateIf([v], a AND b)")]
    FROM (SELECT $3 AS v, number < 12 AS a, number >= 8 AS b FROM numbers(20));"
}

{
    # Every public combinator with every function: the state is forwarded to the nested function, or the
    # intersection is rejected. A new combinator prints `no test template` until it gets a template here.
    echo "SELECT '-- combinators';"
    for f in $FUNCTIONS; do
        for c in $COMBINATORS; do
            case "$c" in
                If|Array|State|Merge)
                    F=fin
                    [ "$c" = State ] && F=fin2
                    echo "SELECT '$f', '$c', toTypeName($(accepted "$f" "$c" a)),
                        $($F "$f" "intersectAggregations($(accepted "$f" "$c" a), $(accepted "$f" "$c" b))") AS r,
                        r = $($F "$f" "$(accepted "$f" "$c" "a AND b")")
                    FROM $(rows "$f");"
                    ;;
                SimpleState)
                    if [ "$f" = groupUniqArray ]; then
                        echo "SELECT '$f', '$c', toTypeName($(rejected "$f" "$c")), 'rejected' FROM $(rows "$f");"
                        echo "SELECT intersectAggregations($(rejected "$f" "$c"), $(rejected "$f" "$c")) FROM $(rows "$f"); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }"
                    else
                        echo "SELECT '$f', '$c', 'not constructible';"
                        echo "SELECT ${f}SimpleState(number) FROM numbers(20); -- { serverError BAD_ARGUMENTS }"
                    fi
                    ;;
                Sparkbar)
                    # `-Sparkbar` needs a numeric result of the nested function.
                    if [ "$f" = groupUniqArray ]; then
                        echo "SELECT '$f', '$c', 'not constructible';"
                        echo "SELECT $(rejected "$f" "$c") FROM numbers(20); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }"
                    else
                        echo "SELECT '$f', '$c', toTypeName($(rejected "$f" "$c")), 'rejected' FROM $(rows "$f");"
                        echo "SELECT intersectAggregations($(rejected "$f" "$c"), $(rejected "$f" "$c")) FROM $(rows "$f"); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }"
                    fi
                    ;;
                ForEach|Distinct|Resample|OrNull|OrDefault|Map|Tuple|ArgMin|ArgMax)
                    echo "SELECT '$f', '$c', toTypeName($(rejected "$f" "$c")), 'rejected' FROM $(rows "$f");"
                    echo "SELECT intersectAggregations($(rejected "$f" "$c"), $(rejected "$f" "$c")) FROM $(rows "$f"); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }"
                    ;;
                *)
                    echo "SELECT '$f', '$c', 'no test template';"
                    ;;
            esac
        done
    done

    # Six representations of the same state in one call, each of them first once: the result has its type.
    echo "SELECT '-- mixed representations';"
    for f in $FUNCTIONS; do
        names=("StateIf" "IfState" "ArrayState" "MergeStateIf" "State type" "Merge type")
        states=(
            "${f}StateIf(number, a)"
            "${f}IfState(number, b)"
            "${f}ArrayState(if(a, [number], []))"
            "${f}MergeStateIf(s, b)"
            "$(accepted "$f" State a)"
            "$(accepted "$f" Merge b)")
        for k in 0 1 2 3 4 5; do
            arguments="${states[$k]}"
            for i in 1 2 3 4 5; do
                arguments="$arguments, ${states[$(((k + i) % 6))]}"
            done
            F=fin
            [ "$k" = 4 ] && F=fin2
            echo "SELECT '$f', '${names[$k]}', toTypeName(intersectAggregations($arguments)),
                $($F "$f" "intersectAggregations($arguments)") AS r,
                r = $(fin "$f" "${f}StateIf(number, a AND b)")
            FROM $(rows "$f");"
        done
    done

    # The argument types: size of the intersection, then [plain, -If, -Array] compared with the state of `a AND b`.
    echo "SELECT '-- data types';"
    while IFS='|' read -r label expression; do
        for f in uniqExact uniq uniqTheta groupUniqArray; do
            check_type "$f" "$label" "$expression"
        done
    done <<< "$TYPES"
    while IFS='|' read -r label expression; do
        check_type groupBitmap "$label" "$expression"
    done <<< "$INT_TYPES"
} | $CLICKHOUSE_CLIENT
