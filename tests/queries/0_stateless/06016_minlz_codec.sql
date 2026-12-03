-- Tags: no-fasttest
-- no-fasttest: the MinLZ library is not built there

-- The `MinLZ` codec: every level reads back what it wrote, for several kinds of data and sizes of blocks; and errors.

DROP TABLE IF EXISTS t_minlz_src;
DROP TABLE IF EXISTS t_minlz;
DROP TABLE IF EXISTS t_minlz_large;
DROP TABLE IF EXISTS t_minlz_kinds;
DROP TABLE IF EXISTS t_minlz_kinds_plain;
DROP TABLE IF EXISTS t_minlz_runs;
DROP TABLE IF EXISTS t_minlz_tiny;

-- `MinLZ` is experimental: without the setting it is rejected.
SET enable_minlz_codec = 0;
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ)) ENGINE = MergeTree ORDER BY x; -- { serverError BAD_ARGUMENTS }

SET enable_minlz_codec = 1;

-- The levels are -1 and 1 to 7.
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(0))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(8))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(260))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(-2))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(18446744073709551615))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(-9223372036854775808))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(1.5))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ('3'))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(1, 2))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_SYNTAX_FOR_CODEC_TYPE }

-- One column for every level, with the same values.
CREATE TABLE t_minlz_src (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_minlz_src
    SELECT number, concat('r', toString(number % 9973), repeat('z', number % 37), toString(cityHash64(number) % 1000))
    FROM numbers(20000);

CREATE TABLE t_minlz
(
    id UInt64,
    s_1 String CODEC(MinLZ(-1)),
    s1 String CODEC(MinLZ(1)),
    s2 String CODEC(MinLZ(2)),
    s3 String CODEC(MinLZ(3)),
    s4 String CODEC(MinLZ(4)),
    s5 String CODEC(MinLZ(5)),
    s6 String CODEC(MinLZ(6)),
    s7 String CODEC(MinLZ(7)),
    sd String CODEC(minlz)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO t_minlz SELECT id, s, s, s, s, s, s, s, s, s FROM t_minlz_src;

SELECT 'rows', count() FROM t_minlz;
SELECT 'levels',
    (SELECT sum(cityHash64(s)) FROM t_minlz_src) AS expected,
    sum(cityHash64(s_1)) = expected, sum(cityHash64(s1)) = expected, sum(cityHash64(s2)) = expected,
    sum(cityHash64(s3)) = expected, sum(cityHash64(s4)) = expected, sum(cityHash64(s5)) = expected,
    sum(cityHash64(s6)) = expected, sum(cityHash64(s7)) = expected, sum(cityHash64(sd)) = expected
FROM t_minlz;

-- The default level is written out, and the name of the codec does not depend on the case it was written in.
SELECT name, compression_codec FROM system.columns
WHERE database = currentDatabase() AND table = 't_minlz' AND name IN ('s_1', 's5', 'sd') ORDER BY name;

-- The definition of the table, with the negative level, and the data are read from the disk again.
DETACH TABLE t_minlz;
ATTACH TABLE t_minlz;
SELECT 'after attach', sum(cityHash64(s_1)) = (SELECT sum(cityHash64(s)) FROM t_minlz_src), sum(cityHash64(s7)) = sum(cityHash64(s2)) FROM t_minlz;

-- Blocks of more than 8 MiB, which the codec splits into several blocks of the MinLZ format.
CREATE TABLE t_minlz_large (id UInt64, s2 String CODEC(MinLZ(2)), s5 String CODEC(MinLZ))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_compress_block_size = 12000000, max_compress_block_size = 20000000;

-- In one thread, so that the rows are one part of about 22 MB, and not several parts of less than 8 MiB each.
SET max_insert_threads = 1;
INSERT INTO t_minlz_large SELECT number, repeat(toString(cityHash64(number)), 16) AS s, s FROM numbers(70000);
SELECT 'large', count(), sum(cityHash64(s2)) = (SELECT sum(cityHash64(repeat(toString(cityHash64(number)), 16))) FROM numbers(70000)),
    sum(cityHash64(s5)) = sum(cityHash64(s2))
FROM t_minlz_large;

-- Kinds of data: long runs of one value, a sequence, values that do not compress, and columns of several streams,
-- with the levels of both types of blocks.
CREATE TABLE t_minlz_kinds
(
    k UInt64,
    zeros UInt64 CODEC(MinLZ(2)),
    zeros_s UInt64 CODEC(MinLZ),
    zeros_f UInt64 CODEC(MinLZ(-1)),
    seq UInt32 CODEC(MinLZ(2)),
    seq_s UInt32 CODEC(MinLZ(6)),
    rnd UInt64 CODEC(MinLZ(2)),
    rnd_s UInt64 CODEC(MinLZ(5)),
    rnd_b UInt64 CODEC(MinLZ(7)),
    f Float64 CODEC(MinLZ(2)),
    f_s Float64 CODEC(MinLZ(4)),
    s String CODEC(MinLZ(2)),
    s_s String CODEC(MinLZ(5)),
    empty String CODEC(MinLZ(5)),
    n Nullable(UInt32) CODEC(MinLZ(2)),
    n_s Nullable(UInt32) CODEC(MinLZ(5)),
    a Array(UInt16) CODEC(MinLZ(3)),
    a_s Array(UInt16) CODEC(MinLZ(7)),
    lc LowCardinality(String) CODEC(MinLZ(1)),
    lc_s LowCardinality(String) CODEC(MinLZ(5)),
    d Int64 CODEC(Delta, MinLZ(1)),
    d_s Int64 CODEC(Delta, MinLZ)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;

CREATE TABLE t_minlz_kinds_plain
(
    k UInt64, zeros UInt64, zeros_s UInt64, zeros_f UInt64, seq UInt32, seq_s UInt32, rnd UInt64, rnd_s UInt64, rnd_b UInt64,
    f Float64, f_s Float64, s String, s_s String, empty String, n Nullable(UInt32), n_s Nullable(UInt32),
    a Array(UInt16), a_s Array(UInt16), lc LowCardinality(String), lc_s LowCardinality(String), d Int64, d_s Int64
)
ENGINE = MergeTree ORDER BY k;

INSERT INTO t_minlz_kinds
WITH
    if(number % 5 = 0, '', concat('value_', toString(number % 10007))) AS str,
    if(number % 3 = 0, NULL, toUInt32(number % 5000)) AS nullable,
    range(number % 5) AS arr,
    toString(number % 17) AS low
SELECT
    number, 0, 0, 0, number, number, cityHash64(number), cityHash64(number), cityHash64(number), number / 7, number / 7,
    str, str, '', nullable, nullable, arr, arr, low, low, toInt64(number) * 3, toInt64(number) * 3
FROM numbers(100003);

INSERT INTO t_minlz_kinds_plain SELECT * FROM t_minlz_kinds;

SELECT 'kinds', count(), (SELECT sum(cityHash64(*)) FROM t_minlz_kinds) = (SELECT sum(cityHash64(*)) FROM t_minlz_kinds_plain) FROM t_minlz_kinds;
SELECT 'values', sum(zeros), sum(zeros_f), sum(seq), sum(seq_s), sum(rnd) = sum(rnd_s), sum(rnd) = sum(rnd_b), sum(n), sum(n_s), sum(length(a)), sum(d), sum(d_s)
FROM t_minlz_kinds;

-- Long runs of a value: a classic block is several times smaller there than a SIMD block, so levels 4 to 7 write the
-- classic one, and the column is as small as with the level of classic blocks (it is 4 to 12 times larger otherwise).
CREATE TABLE t_minlz_runs
(
    k UInt64,
    c_1 UInt64 CODEC(MinLZ(-1)),
    c1 UInt64 CODEC(MinLZ(1)),
    c2 UInt64 CODEC(MinLZ(2)),
    c4 UInt64 CODEC(MinLZ(4)),
    c5 UInt64 CODEC(MinLZ(5)),
    c6 UInt64 CODEC(MinLZ(6)),
    c7 UInt64 CODEC(MinLZ(7))
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, index_granularity = 8192, index_granularity_bytes = '10M',
    min_compress_block_size = 262144, max_compress_block_size = 1048576;

INSERT INTO t_minlz_runs SELECT number, intDiv(number, 3000) AS v, v, v, v, v, v, v FROM numbers(300000);

SELECT 'runs', sum(c_1) = sum(c7), sum(c1) = sum(c4), sum(c2) = sum(c5), sum(c2) = sum(c6) FROM t_minlz_runs;
SELECT 'runs sizes',
    sumIf(data_compressed_bytes, name = 'c4') < 2 * sumIf(data_compressed_bytes, name = 'c_1'),
    sumIf(data_compressed_bytes, name = 'c5') < 2 * sumIf(data_compressed_bytes, name = 'c1'),
    sumIf(data_compressed_bytes, name = 'c6') < 2 * sumIf(data_compressed_bytes, name = 'c2'),
    sumIf(data_compressed_bytes, name = 'c7') < 2 * sumIf(data_compressed_bytes, name = 'c2')
FROM system.columns WHERE database = currentDatabase() AND table = 't_minlz_runs';

-- Blocks of a few bytes, which are stored as they are, and an empty table.
CREATE TABLE t_minlz_tiny (k UInt8 CODEC(MinLZ), s String CODEC(MinLZ(1)), e String CODEC(MinLZ(7)))
ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = 0;
SELECT 'empty', count() FROM t_minlz_tiny;
INSERT INTO t_minlz_tiny VALUES (1, 'a', '');
INSERT INTO t_minlz_tiny SELECT number, toString(number), repeat('x', number) FROM numbers(2, 40);
OPTIMIZE TABLE t_minlz_tiny FINAL;
SELECT 'tiny', count(), sum(k), sum(cityHash64(s)), sum(length(e)) FROM t_minlz_tiny;

DROP TABLE t_minlz_src;
DROP TABLE t_minlz;
DROP TABLE t_minlz_large;
DROP TABLE t_minlz_kinds;
DROP TABLE t_minlz_kinds_plain;
DROP TABLE t_minlz_runs;
DROP TABLE t_minlz_tiny;
