#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The arithmetic and comparison functions have no kernels of their own for a pair of a 512-bit type and another
# numeric type: the other argument is converted in advance, and only the kernels of a few pairs remain.
# The conversion must not change the result. This test checks it for `UInt512` against `UInt256`, which has the kernels:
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

WIDE="UInt512"
NARROW="UInt256"
WIDE_VALUES="['1', '2', '255', '65537', '98765432109876543211', '1000000000000000000000000000057']"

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
EVERYTHING="arithmetic division division_reversed modulo_or_zero bitwise least_greatest midpoint comparison conditional"
# `least`, `greatest` and `midpoint` need a common type of the arguments: a signed and an unsigned integer of the largest width have none.
WITHOUT_COMMON_TYPE="arithmetic division division_reversed modulo_or_zero bitwise comparison conditional"
# The wide integers are not added to floating point numbers, subtracted from or multiplied by them, neither of 256 nor of 512 bits.
INTEGER_WITH_FLOAT="division division_reversed modulo_or_zero comparison conditional"
# `midpoint` of a decimal and a wide integer or a floating point number has no common type.
DECIMAL_WITH_WIDE_NUMBER="arithmetic division division_reversed least_greatest comparison conditional"

{
    check "Int8" "['-127', '-7', '1', '127']" "$WITHOUT_COMMON_TYPE" "with_constants"
    check "UInt8" "['1', '2', '200', '255']" "$EVERYTHING"
    check "Int16" "['-32767', '-255', '3', '32767']" "$WITHOUT_COMMON_TYPE"
    check "UInt16" "['1', '255', '256', '65535']" "$EVERYTHING"
    check "Int32" "['-2147483647', '-65537', '7', '2147483647']" "$WITHOUT_COMMON_TYPE"
    check "UInt32" "['1', '65536', '4000000000', '4294967295']" "$EVERYTHING"
    check "Int64" "['-9223372036854775807', '-4294967297', '11', '9223372036854775807']" "$WITHOUT_COMMON_TYPE"
    check "UInt64" "['1', '4294967296', '9223372036854775808', '18446744073709551615']" "$EVERYTHING" "with_constants"
    check "Int128" "['-170141183460469231731687303715884105727', '-18446744073709551617', '13', '170141183460469231731687303715884105727']" "$WITHOUT_COMMON_TYPE"
    check "UInt128" "['1', '18446744073709551616', '170141183460469231731687303715884105728', '340282366920938463463374607431768211455']" "$EVERYTHING"
    check "Int256" "['-1000000000000000000000000000000000000007', '-340282366920938463463374607431768211457', '17', '1000000000000000000000000000000000000007']" "$WITHOUT_COMMON_TYPE"
    check "UInt256" "['1', '340282366920938463463374607431768211456', '1000000000000000000000000000000000000007', '2000000000000000000000000000000000000011']" "$EVERYTHING" "with_constants"
    check "Float32" "['-1.5', '2.75', '16777217', '123456789']" "$INTEGER_WITH_FLOAT"
    check "Float64" "['-1.5', '3.1', '9007199254740993', '-2.5e15']" "$INTEGER_WITH_FLOAT" "with_constants"
    check "Decimal(38, 20)" "['-999999999999999999.99999999999999999999', '1.00000000000000000001', '1.25', '123456789012345678.12345678901234567890']" "division division_reversed comparison conditional"
    # The result of `least` and `greatest` is a `Decimal(38, 20)`: they throw if the result does not fit into it.
    WIDE_VALUES="['1', '2', '255', '65537', '987654321098765432']" check "Decimal(38, 20)" "['-999999999999999999.99999999999999999999', '1.00000000000000000001', '1.25', '123456789012345678.12345678901234567890']" "least_greatest"
    check "Decimal(76, 30)" "['-9999999999.999999999999999999999999999999', '1.000000000000000000000000000001', '1.125', '1234567890.123456789012345678901234567890']" "$DECIMAL_WITH_WIDE_NUMBER" "with_constants"
} | $CLICKHOUSE_CLIENT
