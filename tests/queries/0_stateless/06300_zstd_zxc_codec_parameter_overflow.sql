-- Codec arguments that do not fit into `int` must be rejected, not wrapped into a valid level or window log.

SET enable_zxc_codec = 1;

CREATE TABLE t_zstd_level (x UInt64 CODEC(ZSTD(4294967297))) ENGINE = Memory; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_zstd_level_max (x UInt64 CODEC(ZSTD(18446744073709551615))) ENGINE = Memory; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_zstd_level_negative (x UInt64 CODEC(ZSTD(-4294967295))) ENGINE = Memory; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_zstd_window (x UInt64 CODEC(ZSTD(1, 4294967316))) ENGINE = Memory; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_zstd_window_negative (x UInt64 CODEC(ZSTD(1, -4294967276))) ENGINE = Memory; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_zxc_level (x UInt64 CODEC(ZXC(4294967297))) ENGINE = Memory; -- { serverError ILLEGAL_CODEC_PARAMETER }
CREATE TABLE t_zxc_level_negative (x UInt64 CODEC(ZXC(-4294967295))) ENGINE = Memory; -- { serverError ILLEGAL_CODEC_PARAMETER }

DROP TABLE IF EXISTS t_codec_valid;
CREATE TABLE t_codec_valid
(
    a UInt64 CODEC(ZSTD(-1)),
    b UInt64 CODEC(ZSTD(22)),
    c UInt64 CODEC(ZSTD(1, 20)),
    d UInt64 CODEC(ZXC(7))
)
ENGINE = Memory;
SELECT name, compression_codec FROM system.columns WHERE database = currentDatabase() AND table = 't_codec_valid' ORDER BY name;
DROP TABLE t_codec_valid;
