#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The text of `Decimal128`, `Decimal256` and `Decimal512` values against the text of their native integers with the point
# put in by string functions: random values of every length, whole numbers, and the extreme values, at the edges of the
# scales. The columns count the mismatches of `toString`, of `toDecimalString` at the scale and at a longer length, and of
# the TSV output with `output_format_decimal_trailing_zeros`.

check()
{
    local bits=$1 precision=$2 scale=$3
    local max_length=$((bits == 512 ? 154 : 77))
    local longer=$((scale + 3 > max_length ? max_length : scale + 3))
    local bytes=$((bits / 8))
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
                SELECT intDiv(bitShiftRight(reinterpretAsInt${bits}(randomString(${bytes})), number % ${bits}), p) * p AS v
                FROM numbers(2000)
                ARRAY JOIN [toInt${bits}(concat('1', repeat('0', ${scale})))] AS p
                UNION ALL
                SELECT arrayJoin([toInt${bits}(0), 1, -1, 10, -10, 99, -99, 100, -100, -5, 5]) AS v
                UNION ALL
                SELECT arrayJoin([
                    toInt${bits}(concat('1', repeat('0', ${scale}))),
                    -toInt${bits}(concat('1', repeat('0', ${scale}))),
                    toInt${bits}(concat('1', repeat('0', ${scale}))) - 1,
                    1 - toInt${bits}(concat('1', repeat('0', ${scale}))),
                    toInt${bits}(concat('1', repeat('0', ${scale}))) + 1,
                    -1 - toInt${bits}(concat('1', repeat('0', ${scale}))),
                    toInt${bits}(concat('5', repeat('0', greatest(${scale}, 1) - 1)))]) AS v
                UNION ALL
                SELECT arrayJoin([
                    reinterpretAsInt${bits}(unhex(concat(repeat('ff', $((bytes - 1))), '7f'))),
                    reinterpretAsInt${bits}(unhex(concat(repeat('00', $((bytes - 1))), '80'))),
                    reinterpretAsInt${bits}(unhex(concat('01', repeat('00', $((bytes - 2))), '80')))]) AS v
            )
        )
        SETTINGS output_format_decimal_trailing_zeros = 1"
}

for scale in 0 1 2 9 17 18 19 20 27 28 37 38; do check 128 38 "$scale"; done
for scale in 0 1 18 19 38 39 40 57 64 65 75 76; do check 256 76 "$scale"; done
for scale in 0 1 19 77 78 152 153; do check 512 153 "$scale"; done
