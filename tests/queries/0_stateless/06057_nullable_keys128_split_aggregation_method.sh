#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `GROUP BY` of at most 8 fixed-width keys, some of them `Nullable`, whose values take 15 or 16 bytes takes
# `nullable_keys128_split` (`nullable_keys128_split_void` without aggregate functions). Fewer bytes take
# `nullable_keys128`; more bytes or more than 8 keys take `nullable_keys256`.

# `a` and `c` are functions of `b`, so `optimize_group_by_function_keys` would drop them from a key that has `b`.
function aggregation_method()
{
    $CLICKHOUSE_CLIENT --send_logs_level=trace -q "
        SELECT $1 FROM (SELECT if(number % 10 = 0, NULL, number) AS a, number AS b, number % 7 AS c FROM numbers(1000))
        GROUP BY ALL SETTINGS optimize_group_by_function_keys = 0 FORMAT Null" 2>&1 \
        | grep -oE 'Aggregation method: [a-z_0-9]+|Exception: .*' | sort -u
}

aggregation_method "a, b, count()"
aggregation_method "a, b"
aggregation_method "if(c = 0, NULL, reinterpretAsUUID(reverse(reinterpretAsFixedString(toUInt128(b))))) AS u, count()"
aggregation_method "a, toInt32(c), toInt16(c), toUInt8(c), count()"
aggregation_method "a, toInt32(c), toInt16(c), count()"
aggregation_method "a, toUInt16(c), toUInt8(c + 1), toUInt8(c + 2), toUInt8(c + 3), toUInt8(c + 4), toUInt8(c + 5), toUInt8(c + 6), count()"
aggregation_method "a, toUInt8(c), toUInt8(c + 1), toUInt8(c + 2), toUInt8(c + 3), toUInt8(c + 4), toUInt8(c + 5), toUInt8(c + 6), toUInt8(c + 7), count()"
aggregation_method "a, b, toUInt8(c), count()"
