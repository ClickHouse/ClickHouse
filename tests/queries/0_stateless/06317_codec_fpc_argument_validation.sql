-- Argument validation of the FPC codec (registerCodecFPC, src/Compression/CompressionCodecFPC.cpp).
-- Expected behaviour: docs/reference/statements/create/table/codec.mdx, section "FPC":
--   `FPC(level, float_size)`, possible level values 1-28 with the default 12.
-- 02584_compressor_codecs.sh already passes FPC(5), FPC(5, 1), FPC(5, 4) and FPC([1,2,3]);
-- an empty argument list, a third argument, a non-literal argument and a level
-- outside the documented range are checked here.
-- A level above 255 is accepted and stored modulo 256 (FPC(257) is kept as FPC(1)):
-- https://github.com/ClickHouse/ClickHouse/issues/142553 . That result is not asserted here.

DROP TABLE IF EXISTS fpc_default_level;
DROP TABLE IF EXISTS fpc_min_level;
DROP TABLE IF EXISTS fpc_max_level;

-- An empty argument list is accepted and keeps the documented default level 12,
-- and both ends of the documented level range are accepted as written.
CREATE TABLE fpc_default_level (x Float64 CODEC(FPC())) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE fpc_min_level (x Float64 CODEC(FPC(1))) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE fpc_max_level (x Float64 CODEC(FPC(28))) ENGINE = MergeTree ORDER BY tuple();

SELECT table, compression_codec FROM system.columns
WHERE database = currentDatabase() AND name = 'x'
  AND table IN ('fpc_default_level', 'fpc_min_level', 'fpc_max_level')
ORDER BY table;

-- The default level and the lowest level both decode exactly what they encoded.
-- fpc_max_level stays empty on purpose: at level 28 each of the two predictor tables holds 2^28 values.
INSERT INTO fpc_default_level SELECT number / 8 FROM numbers(100);
INSERT INTO fpc_min_level SELECT number / 8 FROM numbers(100);
SELECT 'level 12', count(), sum(x) FROM fpc_default_level;
SELECT 'level 1', count(), sum(x) FROM fpc_min_level;

-- At most two parameters.
CREATE TABLE fpc_rejected (x Float64 CODEC(FPC(1, 4, 1))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_SYNTAX_FOR_CODEC_TYPE }

-- A codec argument is not constant-folded, so an expression is not a literal and is refused.
CREATE TABLE fpc_rejected (x Float64 CODEC(FPC(1 + 1))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE fpc_rejected (x Float64 CODEC(FPC(1, 1 + 3))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }

-- A level below 1 or above 28.
CREATE TABLE fpc_rejected (x Float64 CODEC(FPC(0))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE fpc_rejected (x Float64 CODEC(FPC(29))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }

-- The second parameter must be an integer.
CREATE TABLE fpc_rejected (x Float64 CODEC(FPC(1, 'x'))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }

DROP TABLE fpc_default_level;
DROP TABLE fpc_min_level;
DROP TABLE fpc_max_level;
