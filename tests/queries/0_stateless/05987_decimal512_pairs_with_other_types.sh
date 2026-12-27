#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The arithmetic and comparison functions have no kernels of their own for a pair of a 512-bit type and another
# numeric type: the other argument is converted in advance, and only the kernels of a few pairs remain.
# The conversion must not change the result. This test checks it for `Decimal512` against `Decimal256`, which has the kernels:
# on values that fit into 256 bits, the results must be the same.
# For every type of the other argument, it prints the operations that give different results: none is expected.
# For some of the types, the same is checked with a constant instead of each of the arguments.
# There are similar tests for the other 512-bit types.

# The groups of operations: _1 is the 512-bit (or the 256-bit) argument, _2 is the other one.
declare -A OPERATIONS
OPERATIONS[arithmetic]="_1 + _2;_2 + _1;_1 - _2;_2 - _1;_1 * _2;_2 * _1"
OPERATIONS[division]="_1 / _2;intDiv(_1, _2);intDivOrZero(_1, _2);_1 % _2;positiveModulo(_1, _2)"
OPERATIONS[division_reversed]="_2 / _1;intDiv(_2, _1);intDivOrZero(_2, _1);_2 % _1;positiveModulo(_2, _1)"
OPERATIONS[modulo_or_zero]="moduloOrZero(_1, _2);moduloOrZero(_2, _1)"
OPERATIONS[bitwise]="bitAnd(_1, _2);bitAnd(_2, _1);bitOr(_1, _2);bitOr(_2, _1);bitXor(_1, _2);bitXor(_2, _1);gcd(_1, _2);lcm(_2, _1)"
OPERATIONS[least_greatest]="least(_1, _2);least(_2, _1);greatest(_1, _2);greatest(_2, _1)"
OPERATIONS[midpoint]="midpoint(_1, _2);midpoint(_2, _1)"
OPERATIONS[comparison]="_1 = _2;_2 = _1;_1 != _2;_1 < _2;_2 < _1;_1 > _2;_1 <= _2;_2 <= _1;_1 >= _2;[_1] = [_2];(_1, 1) < (_2, 1)"
OPERATIONS[conditional]="if(c, _1, _2);if(c, _2, _1)"

WIDE="Decimal(153, 10)"
NARROW="Decimal(76, 10)"
WIDE_VALUES="['-12345678901234567890.0123456789', '-1.0000000001', '1.5', '3', '99999999999999999999.9999999999']"

# Prints the queries for a type of the other argument.
# Arguments: the type, its values, the groups of operations defined for the pair,
# and `with_constants` if the forms with a constant argument are needed.
function check()
{
    local other=$1 other_values=$2 groups=$3 forms=${4:-}
    local names="" different="" group op operations wide_expression narrow_expression

    for group in $groups
    do
        IFS=';' read -ra operations <<< "${OPERATIONS[$group]}"
        for op in "${operations[@]}"
        do
            wide_expression=${op//_1/a}
            wide_expression=${wide_expression//_2/b}
            narrow_expression=${op//_1/w}
            narrow_expression=${narrow_expression//_2/b}
            names+="${names:+, }'${wide_expression}'"
            different+="${different:+, }toString(${wide_expression}) != toString(${narrow_expression})"
        done
    done

    local result="arrayFilter((name, mismatches) -> mismatches != 0, [${names}], sumForEach([${different}]))"

    echo "WITH CAST(x AS ${WIDE}) AS a, CAST(x AS ${NARROW}) AS w, CAST(y AS ${other}) AS b
        SELECT '${WIDE} and ${other}, columns', ${result}
        FROM (SELECT arrayJoin(${WIDE_VALUES}) AS x, arrayJoin(${other_values}) AS y, toUInt8(cityHash64(x, y) % 2) AS c);"

    [ "$forms" == "with_constants" ] || return 0

    echo "WITH CAST(${WIDE_VALUES}[1] AS ${WIDE}) AS a, CAST(${WIDE_VALUES}[1] AS ${NARROW}) AS w, CAST(y AS ${other}) AS b
        SELECT '${WIDE} and ${other}, constant and column', ${result}
        FROM (SELECT arrayJoin(${other_values}) AS y, toUInt8(cityHash64(y) % 2) AS c);"

    echo "WITH CAST(x AS ${WIDE}) AS a, CAST(x AS ${NARROW}) AS w, CAST(${other_values}[2] AS ${other}) AS b
        SELECT '${WIDE} and ${other}, column and constant', ${result}
        FROM (SELECT arrayJoin(${WIDE_VALUES}) AS x, toUInt8(cityHash64(x) % 2) AS c);"
}

# The groups of operations that are defined for a type of the other argument.
# A decimal is divided only by a decimal of a scale that is not larger. `if` of decimals of different scales is not implemented for 256 bits.
DECIMAL_WITH_SMALLER_SCALE="arithmetic division least_greatest midpoint comparison"
DECIMAL_WITH_LARGER_SCALE="arithmetic division_reversed least_greatest midpoint comparison"
DECIMAL_WITH_NATIVE_NUMBER="arithmetic division division_reversed least_greatest midpoint comparison conditional"
# `midpoint` of a decimal and a wide integer or a floating point number has no common type.
DECIMAL_WITH_WIDE_NUMBER="arithmetic division division_reversed least_greatest comparison conditional"

{
    check "Decimal(9, 4)" "['-99999.9999', '1.0001', '1.5', '7']" "$DECIMAL_WITH_SMALLER_SCALE" "with_constants"
    check "Decimal(9, 0)" "['-999999999', '1', '3', '999999999']" "$DECIMAL_WITH_SMALLER_SCALE"
    check "Decimal(18, 8)" "['-9999999999.99999999', '1.00000001', '2.5', '1234567890.12345678']" "$DECIMAL_WITH_SMALLER_SCALE"
    check "Decimal(18, 12)" "['-999999.999999999999', '1.000000000001', '1.25', '123456.123456789012']" "$DECIMAL_WITH_LARGER_SCALE"
    check "Decimal(38, 20)" "['-999999999999999999.99999999999999999999', '1.00000000000000000001', '1.25', '123456789012345678.12345678901234567890']" "$DECIMAL_WITH_LARGER_SCALE"
    check "Decimal(38, 2)" "['-99999999999999999999.99', '1.01', '3.5', '12345678901234567890.12']" "$DECIMAL_WITH_SMALLER_SCALE"
    check "Decimal(76, 30)" "['-9999999999.999999999999999999999999999999', '1.000000000000000000000000000001', '1.125', '1234567890.123456789012345678901234567890']" "$DECIMAL_WITH_LARGER_SCALE" "with_constants"
    check "Decimal(76, 0)" "['-99999999999999999999', '1', '3', '99999999999999999999']" "$DECIMAL_WITH_SMALLER_SCALE"
    check "Int8" "['-127', '-7', '1', '127']" "$DECIMAL_WITH_NATIVE_NUMBER" "with_constants"
    check "UInt8" "['1', '2', '100', '127']" "$DECIMAL_WITH_NATIVE_NUMBER"
    check "Int16" "['-32767', '-255', '3', '32767']" "$DECIMAL_WITH_NATIVE_NUMBER"
    check "UInt16" "['1', '255', '256', '32767']" "$DECIMAL_WITH_NATIVE_NUMBER"
    check "Int32" "['-2147483647', '-65537', '7', '2147483647']" "$DECIMAL_WITH_NATIVE_NUMBER"
    check "UInt32" "['1', '65536', '2000000000', '2147483647']" "$DECIMAL_WITH_NATIVE_NUMBER"
    check "Int64" "['-9223372036854775807', '-4294967297', '11', '9223372036854775807']" "$DECIMAL_WITH_NATIVE_NUMBER"
    check "UInt64" "['1', '4294967296', '4611686018427387904', '9223372036854775807']" "$DECIMAL_WITH_NATIVE_NUMBER"
    check "Int128" "['-99999999999999999999', '-18446744073709551617', '13', '99999999999999999999']" "$DECIMAL_WITH_WIDE_NUMBER"
    check "UInt128" "['1', '18446744073709551616', '99999999999999999999', '3']" "$DECIMAL_WITH_WIDE_NUMBER"
    check "Int256" "['-99999999999999999999', '-18446744073709551617', '17', '99999999999999999999']" "$DECIMAL_WITH_WIDE_NUMBER"
    check "UInt256" "['1', '18446744073709551616', '99999999999999999999', '5']" "$DECIMAL_WITH_WIDE_NUMBER" "with_constants"
    check "Float32" "['-1.5', '2.75', '16777217', '123456789']" "$DECIMAL_WITH_WIDE_NUMBER"
    check "Float64" "['-1.5', '3.1', '9007199254740993', '-2.5e15']" "$DECIMAL_WITH_WIDE_NUMBER" "with_constants"
} | $CLICKHOUSE_CLIENT
