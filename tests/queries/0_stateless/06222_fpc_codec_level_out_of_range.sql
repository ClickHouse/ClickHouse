-- https://github.com/ClickHouse/ClickHouse/issues/142553
-- The levels of `FPC` are 1 to 28; a level above 255 must not wrap around to one of them.

DROP TABLE IF EXISTS t_fpc_level;

CREATE TABLE t_fpc_level (x Float64 CODEC(FPC(257))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_fpc_level (x Float64 CODEC(FPC(284))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_fpc_level (x Float32 CODEC(FPC(513, 4))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_fpc_level (x Float64 CODEC(FPC(4294967297))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_CODEC_PARAMETER }

CREATE TABLE t_fpc_level (x Float64 CODEC(FPC(28))) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE t_fpc_level MODIFY COLUMN x Float64 CODEC(FPC(268)); -- { serverError ILLEGAL_CODEC_PARAMETER }
SELECT compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't_fpc_level' AND name = 'x';

DROP TABLE t_fpc_level;
