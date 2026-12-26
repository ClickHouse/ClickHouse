-- Tags: no-fasttest
-- no-fasttest: the misa77 library is not built there

-- The `MISA77` codec: every level reads back what it wrote, for several kinds of data and sizes of blocks; and errors.

DROP TABLE IF EXISTS t_misa77_src;
DROP TABLE IF EXISTS t_misa77;
DROP TABLE IF EXISTS t_misa77_large;
DROP TABLE IF EXISTS t_misa77_kinds;
DROP TABLE IF EXISTS t_misa77_kinds_plain;
DROP TABLE IF EXISTS t_misa77_tiny;

-- `MISA77` is experimental: without the setting it is rejected.
SET enable_misa77_codec = 0;
CREATE TABLE t_misa77 (x UInt64 CODEC(MISA77)) ENGINE = MergeTree ORDER BY x; -- { serverError BAD_ARGUMENTS }

SET enable_misa77_codec = 1;

-- The levels are 1 to 6 and 11 to 13.
CREATE TABLE t_misa77 (x UInt64 CODEC(MISA77(0))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_misa77 (x UInt64 CODEC(MISA77(7))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_misa77 (x UInt64 CODEC(MISA77(10))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_misa77 (x UInt64 CODEC(MISA77(14))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_misa77 (x UInt64 CODEC(MISA77(1000000000000))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_misa77 (x UInt64 CODEC(MISA77(-1))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_misa77 (x UInt64 CODEC(MISA77('3'))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_misa77 (x UInt64 CODEC(MISA77(1, 2))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_SYNTAX_FOR_CODEC_TYPE }

-- One column for every level, with the same values. The columns are small, because some levels compress very slowly.
CREATE TABLE t_misa77_src (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_misa77_src
    SELECT number, concat('r', toString(number % 9973), repeat('z', number % 37), toString(cityHash64(number) % 1000))
    FROM numbers(12000);

CREATE TABLE t_misa77
(
    id UInt64,
    s1 String CODEC(MISA77(1)),
    s2 String CODEC(MISA77(2)),
    s3 String CODEC(MISA77(3)),
    s4 String CODEC(MISA77(4)),
    s5 String CODEC(MISA77(5)),
    s6 String CODEC(MISA77(6)),
    s11 String CODEC(MISA77(11)),
    s12 String CODEC(MISA77(12)),
    s13 String CODEC(MISA77(13)),
    sd String CODEC(MISA77)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO t_misa77 SELECT id, s, s, s, s, s, s, s, s, s, s FROM t_misa77_src WHERE id < 3000;

SELECT 'rows', count() FROM t_misa77;
SELECT 'levels',
    (SELECT sum(cityHash64(s)) FROM t_misa77_src WHERE id < 3000) AS expected,
    sum(cityHash64(s1)) = expected, sum(cityHash64(s2)) = expected, sum(cityHash64(s3)) = expected,
    sum(cityHash64(s4)) = expected, sum(cityHash64(s5)) = expected, sum(cityHash64(s6)) = expected,
    sum(cityHash64(s11)) = expected, sum(cityHash64(s12)) = expected, sum(cityHash64(s13)) = expected,
    sum(cityHash64(sd)) = expected
FROM t_misa77;

-- The default level is written out.
SELECT name, compression_codec FROM system.columns
WHERE database = currentDatabase() AND table = 't_misa77' AND name IN ('s6', 's11', 'sd') ORDER BY name;

-- The data is read from the disk again.
DETACH TABLE t_misa77;
ATTACH TABLE t_misa77;
SELECT 'after attach', sum(cityHash64(s3)) = (SELECT sum(cityHash64(s)) FROM t_misa77_src WHERE id < 3000), sum(cityHash64(s11)) = sum(cityHash64(s6)) FROM t_misa77;

-- Blocks larger than 256 KiB, the size at which the levels with entropy coding start another block of their own
-- inside a stream.
CREATE TABLE t_misa77_large (id UInt64, s3 String CODEC(MISA77), s11 String CODEC(MISA77(11)))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_compress_block_size = 400000, max_compress_block_size = 1048576;

INSERT INTO t_misa77_large SELECT id, s, s FROM t_misa77_src;
SELECT 'large', count(), sum(cityHash64(s3)) = (SELECT sum(cityHash64(s)) FROM t_misa77_src), sum(cityHash64(s11)) = sum(cityHash64(s3)) FROM t_misa77_large;

-- Kinds of data: long runs of one value, a sequence, values that do not compress, and columns of several streams.
-- Every column is written with a pure LZ level and with a level with entropy coding.
CREATE TABLE t_misa77_kinds
(
    k UInt64,
    zeros UInt64 CODEC(MISA77),
    zeros_e UInt64 CODEC(MISA77(11)),
    zeros_h UInt64 CODEC(MISA77(6)),
    seq UInt32 CODEC(MISA77),
    seq_e UInt32 CODEC(MISA77(11)),
    rnd UInt64 CODEC(MISA77),
    rnd_e UInt64 CODEC(MISA77(11)),
    rnd_h UInt64 CODEC(MISA77(6)),
    f Float64 CODEC(MISA77),
    f_e Float64 CODEC(MISA77(11)),
    s String CODEC(MISA77),
    s_e String CODEC(MISA77(11)),
    empty String CODEC(MISA77),
    n Nullable(UInt32) CODEC(MISA77),
    n_e Nullable(UInt32) CODEC(MISA77(11)),
    a Array(UInt16) CODEC(MISA77),
    a_e Array(UInt16) CODEC(MISA77(11)),
    lc LowCardinality(String) CODEC(MISA77),
    lc_e LowCardinality(String) CODEC(MISA77(11)),
    d Int64 CODEC(Delta, MISA77),
    d_e Int64 CODEC(Delta, MISA77(11))
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;

CREATE TABLE t_misa77_kinds_plain
(
    k UInt64, zeros UInt64, zeros_e UInt64, zeros_h UInt64, seq UInt32, seq_e UInt32, rnd UInt64, rnd_e UInt64, rnd_h UInt64,
    f Float64, f_e Float64, s String, s_e String, empty String, n Nullable(UInt32), n_e Nullable(UInt32),
    a Array(UInt16), a_e Array(UInt16), lc LowCardinality(String), lc_e LowCardinality(String), d Int64, d_e Int64
)
ENGINE = MergeTree ORDER BY k;

INSERT INTO t_misa77_kinds
WITH
    if(number % 5 = 0, '', concat('value_', toString(number % 10007))) AS str,
    if(number % 3 = 0, NULL, toUInt32(number % 5000)) AS nullable,
    range(number % 5) AS arr,
    toString(number % 17) AS low
SELECT
    number, 0, 0, 0, number, number, cityHash64(number), cityHash64(number), cityHash64(number), number / 7, number / 7,
    str, str, '', nullable, nullable, arr, arr, low, low, toInt64(number) * 3, toInt64(number) * 3
FROM numbers(50003);

INSERT INTO t_misa77_kinds_plain SELECT * FROM t_misa77_kinds;

SELECT 'kinds', count(), (SELECT sum(cityHash64(*)) FROM t_misa77_kinds) = (SELECT sum(cityHash64(*)) FROM t_misa77_kinds_plain) FROM t_misa77_kinds;
SELECT 'values', sum(zeros), sum(zeros_h), sum(seq), sum(seq_e), sum(rnd) = sum(rnd_e), sum(rnd) = sum(rnd_h), sum(n), sum(n_e), sum(length(a)), sum(d), sum(d_e)
FROM t_misa77_kinds;

-- Blocks of a few bytes, which the codec stores as they are, and an empty table.
CREATE TABLE t_misa77_tiny (k UInt8 CODEC(MISA77), s String CODEC(MISA77(6)), e String CODEC(MISA77(13)))
ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = 0;
SELECT 'empty', count() FROM t_misa77_tiny;
INSERT INTO t_misa77_tiny VALUES (1, 'a', '');
INSERT INTO t_misa77_tiny SELECT number, toString(number), repeat('x', number) FROM numbers(2, 40);
OPTIMIZE TABLE t_misa77_tiny FINAL;
SELECT 'tiny', count(), sum(k), sum(cityHash64(s)), sum(length(e)) FROM t_misa77_tiny;

DROP TABLE t_misa77_src;
DROP TABLE t_misa77;
DROP TABLE t_misa77_large;
DROP TABLE t_misa77_kinds;
DROP TABLE t_misa77_kinds_plain;
DROP TABLE t_misa77_tiny;
