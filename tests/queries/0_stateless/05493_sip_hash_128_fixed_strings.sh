#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `sipHash128` hashes the strings of a `FixedString(n)` column in groups of 8 and hashes the rest one by one.
# `sipHash128Keyed` with zero keys gives the same hashes, one string at a time. Blocks of 7, 9 and 1003 rows have 0, 1
# and 125 groups, with 7, 1 and 3 rows left over. Each line counts the rows whose hashes differ, for `FixedString`,
# `Nullable`, `LowCardinality`, `Array`, `Tuple` and `Map`. One query hashes every width in every block, and the lines
# are grouped by the measured block size.
COLUMNS=""
COUNTS=""
for n in $(seq 1 17) 24 31 32 33 63 64 65 100 255 256 1000; do
    COLUMNS+=",
            unhex(substring(arrayStringConcat(arrayMap(i -> hex(cityHash64(number, i)), range($((n / 8 + 1))))), 1, 2 * $n)) AS bytes$n,
            toFixedString(multiIf(number % 11 = 0, '', number % 11 = 1, repeat('\xFF', $n), bytes$n), $n) AS f$n,
            if(number % 7 = 0, NULL, f$n) AS nf$n,
            toLowCardinality(f$n) AS lc$n,
            [f$n, reverse(f$n)] AS a$n,
            (f$n, reverse(f$n)) AS t$n,
            map(f$n, reverse(f$n)) AS m$n"
    COUNTS+="${COUNTS:+,}
        ($n,
        countIf(sipHash128(f$n) != sipHash128Keyed(key, f$n)),
        countIf(NOT isNotDistinctFrom(sipHash128(nf$n), sipHash128Keyed(key, nf$n))),
        countIf(sipHash128(lc$n) != sipHash128Keyed(key, lc$n)),
        countIf(sipHash128(a$n) != sipHash128Keyed(key, a$n)),
        countIf(sipHash128(t$n) != sipHash128Keyed(key, t$n)),
        countIf(sipHash128(m$n) != sipHash128Keyed(key, m$n)))"
done

$CLICKHOUSE_CLIENT -q "
SELECT block, r.1, r.2, r.3, r.4, r.5, r.6, r.7
FROM
(
    WITH (0::UInt64, 0::UInt64) AS key
    SELECT block, [$COUNTS] AS counts
    FROM
    (
        SELECT blockSize() AS block$COLUMNS
        FROM
        (
            SELECT number FROM (SELECT number FROM numbers(63) SETTINGS max_block_size = 7)
            UNION ALL SELECT number FROM (SELECT number FROM numbers(63) SETTINGS max_block_size = 9)
            UNION ALL SELECT number FROM (SELECT number FROM numbers(1003) SETTINGS max_block_size = 1003)
        )
    )
    GROUP BY block
)
ARRAY JOIN counts AS r
ORDER BY block, r.1"
