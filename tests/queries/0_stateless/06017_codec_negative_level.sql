-- A negative level of `ZSTD` and `LZ4HC` is shown as it was written, not as a huge unsigned number.

DROP TABLE IF EXISTS t_codec_negative_level;
CREATE TABLE t_codec_negative_level
(
    a UInt64 CODEC(ZSTD(-5)),
    b UInt64 CODEC(LZ4HC(-3)),
    c UInt64 CODEC(Delta, ZSTD(-1)),
    d UInt64 CODEC(ZSTD(-7, 24)),
    e UInt64 CODEC(ZSTD(3)),
    f UInt64 CODEC(LZ4HC(0)),
    g UInt64
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS default_compression_codec = 'ZSTD(-2)';

SHOW CREATE TABLE t_codec_negative_level;
SELECT name, compression_codec FROM system.columns
WHERE database = currentDatabase() AND table = 't_codec_negative_level' ORDER BY name;

INSERT INTO t_codec_negative_level SELECT number, number, number, number, number, number, number FROM numbers(1000);
SELECT default_compression_codec FROM system.parts
WHERE database = currentDatabase() AND table = 't_codec_negative_level' AND active;

DETACH TABLE t_codec_negative_level;
ATTACH TABLE t_codec_negative_level;
SHOW CREATE TABLE t_codec_negative_level;
SELECT sum(a), sum(b), sum(c), sum(d), sum(e), sum(f), sum(g) FROM t_codec_negative_level;
DROP TABLE t_codec_negative_level;

-- The text that earlier versions stored is the same level.
DROP TABLE IF EXISTS t_codec_negative_level_stored;
CREATE TABLE t_codec_negative_level_stored
(
    a UInt64 CODEC(ZSTD(18446744073709551611)),
    b UInt64 CODEC(LZ4HC(18446744073709551613)),
    c UInt64
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS default_compression_codec = 'ZSTD(18446744073709551611)';
SHOW CREATE TABLE t_codec_negative_level_stored;
INSERT INTO t_codec_negative_level_stored VALUES (1, 2, 3);
SELECT default_compression_codec FROM system.parts
WHERE database = currentDatabase() AND table = 't_codec_negative_level_stored' AND active;
SELECT * FROM t_codec_negative_level_stored;
DROP TABLE t_codec_negative_level_stored;
