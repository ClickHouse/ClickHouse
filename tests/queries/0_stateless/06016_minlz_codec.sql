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

-- The levels are -1, 1, 2 and from 4 to 7.
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(0))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(3))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(8))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(260))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(-2))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(18446744073709551615))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(-9223372036854775808))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ(1.5))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_minlz (x UInt64 CODEC(MinLZ('2'))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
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
    sd String CODEC(minlz)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO t_minlz SELECT id, s, s, s, s FROM t_minlz_src;

SELECT 'rows', count() FROM t_minlz;
SELECT 'levels',
    (SELECT sum(cityHash64(s)) FROM t_minlz_src) AS expected,
    sum(cityHash64(s_1)) = expected, sum(cityHash64(s1)) = expected, sum(cityHash64(s2)) = expected, sum(cityHash64(sd)) = expected
FROM t_minlz;

-- The default level is written out, and the name of the codec does not depend on the case it was written in.
SELECT name, compression_codec FROM system.columns
WHERE database = currentDatabase() AND table = 't_minlz' AND name IN ('s_1', 's2', 'sd') ORDER BY name;

-- The definition of the table, with the negative level, and the data are read from the disk again.
DETACH TABLE t_minlz;
ATTACH TABLE t_minlz;
SELECT 'after attach', sum(cityHash64(s_1)) = (SELECT sum(cityHash64(s)) FROM t_minlz_src), sum(cityHash64(s1)) = sum(cityHash64(s2)) FROM t_minlz;

-- Blocks of more than 8 MiB, which the codec splits into several blocks of the MinLZ format.
CREATE TABLE t_minlz_large (id UInt64, s_1 String CODEC(MinLZ(-1)), s1 String CODEC(MinLZ), s2 String CODEC(MinLZ(2)))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_compress_block_size = 12000000, max_compress_block_size = 20000000;

-- In one thread, so that the rows are one part of about 22 MB, and not several parts of less than 8 MiB each.
SET max_insert_threads = 1;
INSERT INTO t_minlz_large SELECT number, repeat(toString(cityHash64(number)), 16) AS s, s, s FROM numbers(70000);
SELECT 'large', count(), sum(cityHash64(s2)) = (SELECT sum(cityHash64(repeat(toString(cityHash64(number)), 16))) FROM numbers(70000)),
    sum(cityHash64(s1)) = sum(cityHash64(s2)), sum(cityHash64(s_1)) = sum(cityHash64(s2))
FROM t_minlz_large;

-- Kinds of data: long runs of one value, a sequence, values that do not compress, and columns of several streams.
CREATE TABLE t_minlz_kinds
(
    k UInt64,
    zeros UInt64 CODEC(MinLZ(2)),
    zeros_d UInt64 CODEC(MinLZ),
    zeros_f UInt64 CODEC(MinLZ(-1)),
    seq UInt32 CODEC(MinLZ(2)),
    seq_d UInt32 CODEC(MinLZ(1)),
    seq_f UInt32 CODEC(MinLZ(-1)),
    rnd UInt64 CODEC(MinLZ(2)),
    rnd_d UInt64 CODEC(MinLZ(1)),
    rnd_f UInt64 CODEC(MinLZ(-1)),
    f Float64 CODEC(MinLZ(2)),
    f_f Float64 CODEC(MinLZ(-1)),
    s String CODEC(MinLZ(2)),
    s_d String CODEC(MinLZ(1)),
    s_f String CODEC(MinLZ(-1)),
    empty String CODEC(MinLZ(1)),
    n Nullable(UInt32) CODEC(MinLZ(2)),
    n_f Nullable(UInt32) CODEC(MinLZ(-1)),
    a Array(UInt16) CODEC(MinLZ(2)),
    a_d Array(UInt16) CODEC(MinLZ(1)),
    lc LowCardinality(String) CODEC(MinLZ(1)),
    lc_f LowCardinality(String) CODEC(MinLZ(-1)),
    d Int64 CODEC(Delta, MinLZ(1)),
    d_f Int64 CODEC(Delta, MinLZ(-1))
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;

CREATE TABLE t_minlz_kinds_plain
(
    k UInt64, zeros UInt64, zeros_d UInt64, zeros_f UInt64, seq UInt32, seq_d UInt32, seq_f UInt32, rnd UInt64, rnd_d UInt64, rnd_f UInt64,
    f Float64, f_f Float64, s String, s_d String, s_f String, empty String, n Nullable(UInt32), n_f Nullable(UInt32),
    a Array(UInt16), a_d Array(UInt16), lc LowCardinality(String), lc_f LowCardinality(String), d Int64, d_f Int64
)
ENGINE = MergeTree ORDER BY k;

INSERT INTO t_minlz_kinds
WITH
    if(number % 5 = 0, '', concat('value_', toString(number % 10007))) AS str,
    if(number % 3 = 0, NULL, toUInt32(number % 5000)) AS nullable,
    range(number % 5) AS arr,
    toString(number % 17) AS low
SELECT
    number, 0, 0, 0, number, number, number, cityHash64(number), cityHash64(number), cityHash64(number), number / 7, number / 7,
    str, str, str, '', nullable, nullable, arr, arr, low, low, toInt64(number) * 3, toInt64(number) * 3
FROM numbers(100003);

INSERT INTO t_minlz_kinds_plain SELECT * FROM t_minlz_kinds;

SELECT 'kinds', count(), (SELECT sum(cityHash64(*)) FROM t_minlz_kinds) = (SELECT sum(cityHash64(*)) FROM t_minlz_kinds_plain) FROM t_minlz_kinds;
SELECT 'values', sum(zeros), sum(zeros_f), sum(seq), sum(seq_f), sum(rnd) = sum(rnd_d), sum(rnd) = sum(rnd_f), sum(n), sum(n_f), sum(length(a)), sum(d), sum(d_f)
FROM t_minlz_kinds;

-- Long runs of a value in blocks of up to 1 MiB: long copies, and every level makes the data many times smaller.
CREATE TABLE t_minlz_runs
(
    k UInt64,
    c_1 UInt64 CODEC(MinLZ(-1)),
    c1 UInt64 CODEC(MinLZ(1)),
    c2 UInt64 CODEC(MinLZ(2))
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, index_granularity = 8192, index_granularity_bytes = '10M',
    min_compress_block_size = 262144, max_compress_block_size = 1048576;

INSERT INTO t_minlz_runs SELECT number, intDiv(number, 3000) AS v, v, v FROM numbers(300000);

SELECT 'runs', sum(c_1) = sum(c2), sum(c1) = sum(c2), sum(c2) FROM t_minlz_runs;
SELECT 'runs sizes', min(data_uncompressed_bytes > 50 * data_compressed_bytes)
FROM system.columns WHERE database = currentDatabase() AND table = 't_minlz_runs' AND name != 'k';

-- Blocks of a few bytes, which are stored as they are, and an empty table.
CREATE TABLE t_minlz_tiny (k UInt8 CODEC(MinLZ), s String CODEC(MinLZ(-1)), e String CODEC(MinLZ(2)))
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
