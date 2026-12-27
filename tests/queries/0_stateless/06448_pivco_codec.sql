-- Tags: no-fasttest
-- no-fasttest: the pivco library is not built there

-- The `PIVCO` codec: every level reads back what it wrote, for several kinds of data and sizes of blocks; and errors.

DROP TABLE IF EXISTS t_pivco_src;
DROP TABLE IF EXISTS t_pivco;
DROP TABLE IF EXISTS t_pivco_large;
DROP TABLE IF EXISTS t_pivco_kinds;
DROP TABLE IF EXISTS t_pivco_kinds_plain;
DROP TABLE IF EXISTS t_pivco_tiny;

-- `PIVCO` is experimental: without the setting it is rejected.
SET enable_pivco_codec = 0;
CREATE TABLE t_pivco (x UInt64 CODEC(PIVCO)) ENGINE = MergeTree ORDER BY x; -- { serverError BAD_ARGUMENTS }

SET enable_pivco_codec = 1;

CREATE TABLE t_pivco (x UInt64 CODEC(PIVCO(0))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_pivco (x UInt64 CODEC(PIVCO(4))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_pivco (x UInt64 CODEC(PIVCO(1000000000000))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_pivco (x UInt64 CODEC(PIVCO(-1))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_pivco (x UInt64 CODEC(PIVCO('3'))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_pivco (x UInt64 CODEC(PIVCO(1, 2))) ENGINE = MergeTree ORDER BY x; -- { serverError ILLEGAL_SYNTAX_FOR_CODEC_TYPE }

CREATE TABLE t_pivco_src (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_pivco_src
    SELECT number, concat('r', toString(number % 9973), repeat('z', number % 37), toString(cityHash64(number) % 1000))
    FROM numbers(50000);

CREATE TABLE t_pivco
(
    id UInt64,
    s1 String CODEC(PIVCO(1)),
    s2 String CODEC(PIVCO(2)),
    s3 String CODEC(PIVCO(3)),
    sd String CODEC(PIVCO)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0;

INSERT INTO t_pivco SELECT id, s, s, s, s FROM t_pivco_src;

SELECT 'rows', count() FROM t_pivco;
SELECT 'levels',
    (SELECT sum(cityHash64(s)) FROM t_pivco_src) AS expected,
    sum(cityHash64(s1)) = expected, sum(cityHash64(s2)) = expected, sum(cityHash64(s3)) = expected,
    sum(cityHash64(sd)) = expected
FROM t_pivco;

-- The default level is written out, and every level makes the data smaller.
SELECT name, compression_codec, data_compressed_bytes < data_uncompressed_bytes FROM system.columns
WHERE database = currentDatabase() AND table = 't_pivco' AND name LIKE 's%' ORDER BY name;

-- The data is read from the disk again.
DETACH TABLE t_pivco;
ATTACH TABLE t_pivco;
SELECT 'after attach', sum(cityHash64(s1)) = (SELECT sum(cityHash64(s)) FROM t_pivco_src), sum(cityHash64(s2)) = sum(cityHash64(s3)) FROM t_pivco;

-- Blocks of many blocks of the library (32 KiB) and of more than one tree (128 KiB).
CREATE TABLE t_pivco_large (id UInt64, s1 String CODEC(PIVCO(1)), s3 String CODEC(PIVCO))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_compress_block_size = 400000, max_compress_block_size = 1048576;

INSERT INTO t_pivco_large SELECT id, s, s FROM t_pivco_src;
SELECT 'large', count(), sum(cityHash64(s1)) = (SELECT sum(cityHash64(s)) FROM t_pivco_src), sum(cityHash64(s3)) = sum(cityHash64(s1)) FROM t_pivco_large;

-- Kinds of data: one value, a sequence, values that do not compress, columns of several streams, and other codecs before.
CREATE TABLE t_pivco_kinds
(
    k UInt64,
    zeros UInt64 CODEC(PIVCO),
    zeros_1 UInt64 CODEC(PIVCO(1)),
    seq UInt32 CODEC(PIVCO),
    rnd UInt64 CODEC(PIVCO),
    rnd_1 UInt64 CODEC(PIVCO(1)),
    f Float64 CODEC(PIVCO(3)),
    s String CODEC(PIVCO),
    empty String CODEC(PIVCO),
    n Nullable(UInt32) CODEC(PIVCO),
    a Array(UInt16) CODEC(PIVCO(2)),
    lc LowCardinality(String) CODEC(PIVCO),
    d Int64 CODEC(Delta, PIVCO),
    t Int32 CODEC(T64, PIVCO(1))
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1;

CREATE TABLE t_pivco_kinds_plain
(
    k UInt64, zeros UInt64, zeros_1 UInt64, seq UInt32, rnd UInt64, rnd_1 UInt64, f Float64, s String, empty String,
    n Nullable(UInt32), a Array(UInt16), lc LowCardinality(String), d Int64, t Int32
)
ENGINE = MergeTree ORDER BY k;

INSERT INTO t_pivco_kinds
WITH if(number % 5 = 0, '', concat('value_', toString(number % 10007))) AS str
SELECT
    number, 0, 0, number, cityHash64(number), cityHash64(number), number / 7, str, '',
    if(number % 3 = 0, NULL, toUInt32(number % 5000)), range(number % 5), toString(number % 17),
    toInt64(number) * 3, number % 1000
FROM numbers(50003);

INSERT INTO t_pivco_kinds_plain SELECT * FROM t_pivco_kinds;

SELECT 'kinds', count(), (SELECT sum(cityHash64(*)) FROM t_pivco_kinds) = (SELECT sum(cityHash64(*)) FROM t_pivco_kinds_plain) FROM t_pivco_kinds;
SELECT 'values', sum(zeros), sum(zeros_1), sum(seq), sum(rnd) = sum(rnd_1), sum(n), sum(length(a)), sum(d), sum(t)
FROM t_pivco_kinds;

-- Blocks of a few bytes, and an empty table.
CREATE TABLE t_pivco_tiny (k UInt8 CODEC(PIVCO), s String CODEC(PIVCO(1)), e String CODEC(PIVCO(3)))
ENGINE = MergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = 0;
SELECT 'empty', count() FROM t_pivco_tiny;
INSERT INTO t_pivco_tiny VALUES (1, 'a', '');
INSERT INTO t_pivco_tiny SELECT number, toString(number), repeat('x', number) FROM numbers(2, 40);
OPTIMIZE TABLE t_pivco_tiny FINAL;
SELECT 'tiny', count(), sum(k), sum(cityHash64(s)), sum(length(e)) FROM t_pivco_tiny;

DROP TABLE t_pivco_src;
DROP TABLE t_pivco;
DROP TABLE t_pivco_large;
DROP TABLE t_pivco_kinds;
DROP TABLE t_pivco_kinds_plain;
DROP TABLE t_pivco_tiny;
