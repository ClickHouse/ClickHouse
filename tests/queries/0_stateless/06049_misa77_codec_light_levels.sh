#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the misa77 library is not built there

# Levels 1 to 5 of the `MISA77` codec write a format with long matches and with distances from 16 bytes.
# Every level reads back what it wrote: runs of literals and matches of the lengths around the limits of the encoding,
# runs of values of every width, blocks that are larger than the longest distance, and a match that is longer than
# the longest one that a sequence holds.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_misa77_light_strings;
    DROP TABLE IF EXISTS t_misa77_light_runs;

    -- A row is a run of bytes that do not repeat, and then a piece of the first row: a run of literals and a match.
    -- (The bytes are made of hashes without zero bytes: the conversion to a string drops the zero bytes at the end.)
    CREATE TABLE t_misa77_light_strings (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO t_misa77_light_strings
    WITH
        [0, 1, 6, 7, 8, 16, 17, 32, 33, 64, 65, 100, 254, 255, 256, 509, 510, 511, 1000] AS lits,
        [3, 4, 5, 15, 16, 30, 31, 32, 33, 34, 35, 62, 63, 64, 65, 66, 95, 96, 97, 127, 128, 129, 287, 288, 289, 290, 1000, 3000] AS lens,
        lits[1 + number % length(lits)] AS lit,
        lens[1 + intDiv(number, length(lits)) % length(lens)] AS len,
        arrayStringConcat(arrayMap(j -> reinterpretAsString(bitOr(cityHash64(j), 0x0101010101010101)), range(500))) AS pool
    SELECT
        number,
        if(number = 0, pool, concat(
            substring(arrayStringConcat(arrayMap(j -> reinterpretAsString(bitOr(cityHash64(number, j), 0x0101010101010101)), range(intDiv(lit + 7, 8)))), 1, lit),
            substring(pool, 1 + cityHash64(number, 'offset') % (4000 - len), len)))
    FROM numbers(1597);

    -- Runs of 1 to 5000 values of 1 to 24 bytes. A run of a value of 1, 2, 4, 8 or 16 bytes is a match at the distance
    -- of 16 bytes, the shortest one. The column of zeros is one match as long as its block.
    CREATE TABLE t_misa77_light_runs
    (
        g UInt64, i UInt64, u8 UInt8, u16 UInt16, u32 UInt32, u64 UInt64, u128 UInt128,
        f3 FixedString(3), f5 FixedString(5), f12 FixedString(12), f24 FixedString(24), z UInt64
    )
    ENGINE = MergeTree ORDER BY (g, i);
    INSERT INTO t_misa77_light_runs
    SELECT
        g, i, toUInt8(v % 256), toUInt16(v % 65536), toUInt32(v % 4294967296), v, toUInt128(v) * cityHash64(v),
        toFixedString(substring(h, 1, 3), 3), toFixedString(substring(h, 1, 5), 5),
        toFixedString(substring(h, 1, 12), 12), toFixedString(substring(h, 1, 24), 24), 0
    FROM
    (
        SELECT
            number AS g, cityHash64(number) AS v, hex(sipHash128(number)) AS h,
            [1, 2, 3, 5, 9, 17, 33, 40, 100, 300, 5000][1 + number % 11] AS r
        FROM numbers(66)
    )
    ARRAY JOIN range(r) AS i;
"

for level in 1 2 3 4 5
do
    $CLICKHOUSE_CLIENT --enable_misa77_codec 1 -q "
        DROP TABLE IF EXISTS t_misa77_light_strings_$level;
        DROP TABLE IF EXISTS t_misa77_light_runs_$level;

        CREATE TABLE t_misa77_light_strings_$level (id UInt64, s String CODEC(MISA77($level)))
        ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
        INSERT INTO t_misa77_light_strings_$level SELECT * FROM t_misa77_light_strings;

        -- Blocks of 300 KB and more: the distances are 64 KiB at most.
        CREATE TABLE t_misa77_light_runs_$level
        (
            g UInt64, i UInt64,
            u8 UInt8 CODEC(MISA77($level)), u16 UInt16 CODEC(MISA77($level)), u32 UInt32 CODEC(MISA77($level)),
            u64 UInt64 CODEC(MISA77($level)), u128 UInt128 CODEC(MISA77($level)),
            f3 FixedString(3) CODEC(MISA77($level)), f5 FixedString(5) CODEC(MISA77($level)),
            f12 FixedString(12) CODEC(MISA77($level)), f24 FixedString(24) CODEC(MISA77($level)),
            z UInt64 CODEC(MISA77($level))
        )
        ENGINE = MergeTree ORDER BY (g, i)
        SETTINGS min_bytes_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1,
            min_compress_block_size = 300000, max_compress_block_size = 1048576;
        INSERT INTO t_misa77_light_runs_$level SELECT * FROM t_misa77_light_runs;

        SELECT
            'level $level',
            (SELECT sum(cityHash64(*)) FROM t_misa77_light_strings_$level) = (SELECT sum(cityHash64(*)) FROM t_misa77_light_strings),
            (SELECT sum(cityHash64(*)) FROM t_misa77_light_runs_$level) = (SELECT sum(cityHash64(*)) FROM t_misa77_light_runs),
            -- 264 KB of zeros: three bytes for every 32 would be 25 KB
            (SELECT sum(column_data_compressed_bytes) < 2000 FROM system.parts_columns
                WHERE database = currentDatabase() AND table = 't_misa77_light_runs_$level' AND active AND column = 'z');

        DROP TABLE t_misa77_light_strings_$level;
        DROP TABLE t_misa77_light_runs_$level;
    "
done

# One match of 17.1 MB in one block: a sequence holds 16.7 MB at most, so it is written as two.
# (The slowest of these levels does not look for matches that long.)
$CLICKHOUSE_CLIENT --enable_misa77_codec 1 -q "
    DROP TABLE IF EXISTS t_misa77_light_huge;
    CREATE TABLE t_misa77_light_huge (id UInt64, s String CODEC(MISA77(1)))
    ENGINE = MergeTree ORDER BY id
    SETTINGS min_bytes_for_wide_part = 0, min_compress_block_size = 17000000, max_compress_block_size = 33554432;
    INSERT INTO t_misa77_light_huge SELECT 1, repeat(repeat('xyz', 1000), 5700);

    SELECT
        'huge',
        (SELECT sum(cityHash64(s)) FROM t_misa77_light_huge) = cityHash64(repeat(repeat('xyz', 1000), 5700)),
        (SELECT sum(column_data_compressed_bytes) < 2000 FROM system.parts_columns
            WHERE database = currentDatabase() AND table = 't_misa77_light_huge' AND active AND column = 's');

    DROP TABLE t_misa77_light_huge;
    DROP TABLE t_misa77_light_strings;
    DROP TABLE t_misa77_light_runs;
"
