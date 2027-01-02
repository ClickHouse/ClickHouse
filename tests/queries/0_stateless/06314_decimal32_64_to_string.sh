#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The text of `Decimal32` and `Decimal64` values against the text of their native integers with the point put in by
# string functions: random values of every length, whole numbers, values with trailing zeros at every depth, multiples
# of 2^scale, and the extreme values, at every scale. The columns count the mismatches of `toString`, of
# `toDecimalString` at the scale and at a longer length, and of the TSV output with `output_format_decimal_trailing_zeros`.

check()
{
    local bits=$1 precision=$2 scale=$3
    local longer=$((scale + 3))
    local bytes=$((bits / 8))
    local int="toInt${bits}"
    ${CLICKHOUSE_CLIENT} --query "
        WITH
            toString(v) AS integer_text,
            if(v < 0, substring(integer_text, 2), integer_text) AS digits,
            if(length(digits) > ${scale}, substring(digits, 1, length(digits) - ${scale}), '0') AS whole,
            leftPad(substring(digits, greatest(length(digits) - ${scale}, 0) + 1), ${scale}, '0') AS fraction,
            replaceRegexpOne(fraction, '0+\$', '') AS trimmed,
            if(v < 0, '-', '') AS sign
        SELECT ${bits}, ${scale},
            countIf(toString(d) != concat(sign, whole, if(trimmed = '', '', concat('.', trimmed)))),
            countIf(toDecimalString(d, ${scale}) != concat(sign, whole, if(${scale} = 0, '', concat('.', fraction)))),
            countIf(toDecimalString(d, ${longer}) != concat(sign, whole, '.', fraction, repeat('0', ${longer} - ${scale}))),
            countIf(formatRow('TSV', d) != concat(sign, whole, if(${scale} = 0, '', concat('.', fraction)), '\n'))
        FROM
        (
            SELECT v, reinterpret(v, 'Decimal(${precision}, ${scale})') AS d
            FROM
            (
                SELECT bitShiftRight(reinterpretAsInt${bits}(randomString(${bytes})), number % ${bits}) AS v FROM numbers(20000)
                UNION ALL
                SELECT ${int}(intDiv(bitShiftRight(reinterpretAsInt${bits}(randomString(${bytes})), number % ${bits}), p) * p) AS v
                FROM numbers(4000)
                ARRAY JOIN [${int}(concat('1', repeat('0', ${scale}))), ${int}(concat('1', repeat('0', number % (${scale} + 1))))] AS p
                UNION ALL
                SELECT bitAnd(bitShiftRight(reinterpretAsInt${bits}(randomString(${bytes})), number % ${bits}),
                    -bitShiftLeft(${int}(1), ${scale})) AS v
                FROM numbers(2000)
                UNION ALL
                SELECT ${int}(arrayJoin([0, 1, -1, 10, -10, 99, -99, 100, -100, -5, 5])) AS v
                UNION ALL
                SELECT ${int}(arrayJoin([
                    ${int}(concat('1', repeat('0', ${scale}))),
                    -${int}(concat('1', repeat('0', ${scale}))),
                    ${int}(concat('1', repeat('0', ${scale}))) - 1,
                    1 - ${int}(concat('1', repeat('0', ${scale}))),
                    ${int}(concat('1', repeat('0', ${scale}))) + 1,
                    -1 - ${int}(concat('1', repeat('0', ${scale}))),
                    ${int}(concat('5', repeat('0', greatest(${scale}, 1) - 1)))])) AS v
                UNION ALL
                SELECT arrayJoin([
                    reinterpretAsInt${bits}(unhex(concat(repeat('ff', $((bytes - 1))), '7f'))),
                    reinterpretAsInt${bits}(unhex(concat(repeat('00', $((bytes - 1))), '80'))),
                    reinterpretAsInt${bits}(unhex(concat('01', repeat('00', $((bytes - 2))), '80')))]) AS v
            )
        )
        SETTINGS output_format_decimal_trailing_zeros = 1"
}

for scale in $(seq 0 9); do check 32 9 "$scale"; done
for scale in $(seq 0 18); do check 64 18 "$scale"; done
