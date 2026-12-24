-- The levels 4 to 7 of the `MinLZ` codec, which write blocks with entropy coding:
-- every level reads back what it wrote for several kinds of data, and the data is smaller than at the levels without it.

SET enable_minlz_codec = 1;

DROP TABLE IF EXISTS t_minlz_entropy_src;
DROP TABLE IF EXISTS t_minlz_entropy;
DROP TABLE IF EXISTS t_minlz_entropy_kinds;
DROP TABLE IF EXISTS t_minlz_entropy_kinds_plain;
DROP TABLE IF EXISTS t_minlz_entropy_large;
DROP TABLE IF EXISTS t_minlz_entropy_tiny;
DROP TABLE IF EXISTS t_minlz_entropy_small;

-- Text with a skewed distribution of bytes and with repeats at many distances: every stream of a block gets a table.
CREATE TABLE t_minlz_entropy_src (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_minlz_entropy_src
    SELECT
        number,
        concat(
            arrayStringConcat(arrayMap(i -> ['the', 'of', 'and', 'to', 'in', 'is', 'that', 'for', 'it', 'as', 'was', 'with', 'be', 'by', 'on', 'not']
                [1 + cityHash64(number, i) % 16], range(3 + number % 11)), ' '),
            ' id=', toString(cityHash64(number) % 100000),
            ' url=/path/', toString(number % 977), '/', hex(cityHash64(number, 1) % 65536))
    FROM numbers(60000);

CREATE TABLE t_minlz_entropy
(
    id UInt64,
    s1 String CODEC(MinLZ(1)),
    s2 String CODEC(MinLZ(2)),
    s4 String CODEC(MinLZ(4)),
    s5 String CODEC(MinLZ(5)),
    s6 String CODEC(MinLZ(6)),
    s7 String CODEC(MinLZ(7))
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO t_minlz_entropy SELECT id, s, s, s, s, s, s FROM t_minlz_entropy_src;

SELECT 'levels',
    (SELECT sum(cityHash64(s)) FROM t_minlz_entropy_src) AS expected,
    sum(cityHash64(s4)) = expected, sum(cityHash64(s5)) = expected, sum(cityHash64(s6)) = expected, sum(cityHash64(s7)) = expected
FROM t_minlz_entropy;

SELECT name, compression_codec FROM system.columns
WHERE database = currentDatabase() AND table = 't_minlz_entropy' AND name LIKE 's%' ORDER BY name;

-- The blocks with entropy coding are smaller than the blocks without it, and a higher level is not larger.
SELECT 'sizes',
    sumIf(data_compressed_bytes, name = 's4') < 0.9 * sumIf(data_compressed_bytes, name = 's1'),
    sumIf(data_compressed_bytes, name = 's5') < 0.9 * sumIf(data_compressed_bytes, name = 's2'),
    sumIf(data_compressed_bytes, name = 's5') <= sumIf(data_compressed_bytes, name = 's4'),
    sumIf(data_compressed_bytes, name = 's6') <= sumIf(data_compressed_bytes, name = 's5'),
    sumIf(data_compressed_bytes, name = 's7') <= sumIf(data_compressed_bytes, name = 's6')
FROM system.columns WHERE database = currentDatabase() AND table = 't_minlz_entropy';

-- The definition of the table and the data are read from the disk again.
DETACH TABLE t_minlz_entropy;
ATTACH TABLE t_minlz_entropy;
SELECT 'after attach', sum(cityHash64(s4)) = (SELECT sum(cityHash64(s)) FROM t_minlz_entropy_src), sum(cityHash64(s5)) = sum(cityHash64(s7))
FROM t_minlz_entropy;

-- Kinds of data: long runs of one value (a block without entropy coding is smaller there, and it is what is written),
-- a sequence (the literals are stored as differences where it helps), values that do not compress (stored as they are),
-- floating point numbers, short and empty strings, and columns of several streams.
CREATE TABLE t_minlz_entropy_kinds
(
    k UInt64,
    zeros4 UInt64 CODEC(MinLZ(4)),
    zeros7 UInt64 CODEC(MinLZ(7)),
    runs5 UInt64 CODEC(MinLZ(5)),
    runs6 UInt64 CODEC(MinLZ(6)),
    seq4 UInt32 CODEC(MinLZ(4)),
    seq5 UInt32 CODEC(MinLZ(5)),
    seq6 UInt32 CODEC(MinLZ(6)),
    seq7 UInt32 CODEC(MinLZ(7)),
    rnd4 UInt64 CODEC(MinLZ(4)),
    rnd7 UInt64 CODEC(MinLZ(7)),
    low4 UInt64 CODEC(MinLZ(4)),
    low5 UInt64 CODEC(MinLZ(5)),
    low6 UInt64 CODEC(MinLZ(6)),
    low7 UInt64 CODEC(MinLZ(7)),
    f5 Float64 CODEC(MinLZ(5)),
    f7 Float64 CODEC(MinLZ(7)),
    s4 String CODEC(MinLZ(4)),
    s5 String CODEC(MinLZ(5)),
    s6 String CODEC(MinLZ(6)),
    s7 String CODEC(MinLZ(7)),
    empty5 String CODEC(MinLZ(5)),
    n6 Nullable(UInt32) CODEC(MinLZ(6)),
    a5 Array(UInt16) CODEC(MinLZ(5)),
    lc4 LowCardinality(String) CODEC(MinLZ(4)),
    d6 Int64 CODEC(Delta, MinLZ(6)),
    t7 DateTime CODEC(DoubleDelta, MinLZ(7))
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;

CREATE TABLE t_minlz_entropy_kinds_plain
(
    k UInt64, zeros4 UInt64, zeros7 UInt64, runs5 UInt64, runs6 UInt64, seq4 UInt32, seq5 UInt32, seq6 UInt32, seq7 UInt32,
    rnd4 UInt64, rnd7 UInt64, low4 UInt64, low5 UInt64, low6 UInt64, low7 UInt64, f5 Float64, f7 Float64,
    s4 String, s5 String, s6 String, s7 String, empty5 String, n6 Nullable(UInt32), a5 Array(UInt16), lc4 LowCardinality(String),
    d6 Int64, t7 DateTime
)
ENGINE = MergeTree ORDER BY k;

INSERT INTO t_minlz_entropy_kinds
WITH
    intDiv(number, 5000) AS run,
    cityHash64(number) AS random,
    cityHash64(number) % 1000 AS low,
    if(number % 5 = 0, '', concat('value_', toString(number % 10007), '_', toString(cityHash64(number) % 100))) AS str,
    if(number % 3 = 0, NULL, toUInt32(number % 5000)) AS nullable,
    range(number % 5) AS arr
SELECT
    number, 0, 0, run, run, number, number, number, number, random, random, low, low, low, low, number / 7, number / 7,
    str, str, str, str, '', nullable, arr, toString(number % 17), toInt64(number) * 3, toDateTime('2026-01-01 00:00:00') + number * 7
FROM numbers(200003);

INSERT INTO t_minlz_entropy_kinds_plain SELECT * FROM t_minlz_entropy_kinds;

SELECT 'kinds', count(), (SELECT sum(cityHash64(*)) FROM t_minlz_entropy_kinds) = (SELECT sum(cityHash64(*)) FROM t_minlz_entropy_kinds_plain)
FROM t_minlz_entropy_kinds;
SELECT 'values', sum(zeros4), sum(zeros7), sum(runs5) = sum(runs6), sum(seq4), sum(seq7), sum(rnd4) = sum(rnd7), sum(low4), sum(low7), sum(n6), sum(length(a5)), sum(d6)
FROM t_minlz_entropy_kinds;

-- Long runs are many times smaller, and the values that do not compress take no more than their size and the frames.
SELECT 'kinds sizes',
    minIf(data_uncompressed_bytes > 100 * data_compressed_bytes, name LIKE 'zeros%' OR name LIKE 'runs%'),
    minIf(data_compressed_bytes < 1.01 * data_uncompressed_bytes, name LIKE 'rnd%'),
    minIf(data_uncompressed_bytes > 3 * data_compressed_bytes, name LIKE 'low%')
FROM system.columns WHERE database = currentDatabase() AND table = 't_minlz_entropy_kinds';

-- Blocks of more than 8 MiB, which the codec splits into several blocks of the MinLZ format,
-- and so many short operations in a block that it has several chunks.
CREATE TABLE t_minlz_entropy_large (id UInt64, s4 String CODEC(MinLZ(4)), s5 String CODEC(MinLZ(5)), s6 String CODEC(MinLZ(6)))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_compress_block_size = 12000000, max_compress_block_size = 20000000;

-- In one thread, so that the rows are one part of about 22 MB, and not several parts of less than 8 MiB each.
SET max_insert_threads = 1;
INSERT INTO t_minlz_entropy_large
    SELECT number, concat(toString(cityHash64(number) % 100000), '-', toString(number % 1000), '-', repeat(toString(cityHash64(number, 2) % 100), 2)) AS s, s, s
    FROM numbers(1200000);
SELECT 'large', count(),
    sum(cityHash64(s4)) = (SELECT sum(cityHash64(concat(toString(cityHash64(number) % 100000), '-', toString(number % 1000), '-', repeat(toString(cityHash64(number, 2) % 100), 2)))) FROM numbers(1200000)),
    sum(cityHash64(s5)) = sum(cityHash64(s4)), sum(cityHash64(s6)) = sum(cityHash64(s4))
FROM t_minlz_entropy_large;

-- Blocks of a few bytes, which are stored as they are, and an empty table.
CREATE TABLE t_minlz_entropy_tiny (k UInt8 CODEC(MinLZ(4)), s String CODEC(MinLZ(5)), e String CODEC(MinLZ(7)))
ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = 0;
SELECT 'empty', count() FROM t_minlz_entropy_tiny;
INSERT INTO t_minlz_entropy_tiny VALUES (1, 'a', '');
INSERT INTO t_minlz_entropy_tiny SELECT number, toString(number), repeat('x', number) FROM numbers(2, 200);
OPTIMIZE TABLE t_minlz_entropy_tiny FINAL;
SELECT 'tiny', count(), sum(k), sum(cityHash64(s)), sum(length(e)) FROM t_minlz_entropy_tiny;

-- Small data, where the tables of the codes take more than the codes save: the levels 4 to 7 write a block
-- without entropy coding if it is smaller, so a small column is never larger than at the levels -1, 1 and 2.
CREATE TABLE t_minlz_entropy_small
(
    id UInt16,
    c_1 String CODEC(MinLZ(-1)), c1 String CODEC(MinLZ(1)), c2 String CODEC(MinLZ(2)),
    c4 String CODEC(MinLZ(4)), c5 String CODEC(MinLZ(5)), c6 String CODEC(MinLZ(6)), c7 String CODEC(MinLZ(7))
)
ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO t_minlz_entropy_small
    SELECT number, concat('city=', ['Amsterdam', 'Berlin', 'Lisbon', 'Oslo'][1 + number % 4], ';n=', toString(number * 7 % 13)) AS s, s, s, s, s, s, s
    FROM numbers(70);
SELECT 'small', count(), sum(cityHash64(c4)) = sum(cityHash64(c_1)), sum(cityHash64(c5)) = sum(cityHash64(c_1)),
    sum(cityHash64(c6)) = sum(cityHash64(c_1)), sum(cityHash64(c7)) = sum(cityHash64(c_1))
FROM t_minlz_entropy_small;
SELECT 'small sizes',
    sumIf(data_compressed_bytes, name = 'c1') < sumIf(data_uncompressed_bytes, name = 'c1') / 2,
    sumIf(data_compressed_bytes, name = 'c4') <= sumIf(data_compressed_bytes, name = 'c_1'),
    sumIf(data_compressed_bytes, name = 'c5') <= sumIf(data_compressed_bytes, name = 'c1'),
    sumIf(data_compressed_bytes, name = 'c6') <= sumIf(data_compressed_bytes, name = 'c2'),
    sumIf(data_compressed_bytes, name = 'c7') <= sumIf(data_compressed_bytes, name = 'c2')
FROM system.columns WHERE database = currentDatabase() AND table = 't_minlz_entropy_small';

DROP TABLE t_minlz_entropy_small;
DROP TABLE t_minlz_entropy_src;
DROP TABLE t_minlz_entropy;
DROP TABLE t_minlz_entropy_kinds;
DROP TABLE t_minlz_entropy_kinds_plain;
DROP TABLE t_minlz_entropy_large;
DROP TABLE t_minlz_entropy_tiny;
