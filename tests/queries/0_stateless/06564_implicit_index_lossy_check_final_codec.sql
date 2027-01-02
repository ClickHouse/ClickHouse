-- The implicit indices over lossy columns are checked against the final columns of an `ALTER`, not after each
-- of its commands: an intermediate command may pair a codec with a type it does not support.

DROP TABLE IF EXISTS t_codec_alter;
CREATE TABLE t_codec_alter
(
    e UInt64 CODEC(T64, LZ4),
    c UInt64 ALIAS toUInt64(e)
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 1, add_minmax_index_for_string_columns = 0;
INSERT INTO t_codec_alter (e) VALUES (7);

ALTER TABLE t_codec_alter MODIFY COLUMN e String, MODIFY COLUMN e CODEC(ZSTD) SETTINGS mutations_sync = 2;
SELECT e, c, toTypeName(e) FROM t_codec_alter;
SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_codec_alter' ORDER BY name;

-- The type changes back within the same `ALTER`, so the codec stays valid.
ALTER TABLE t_codec_alter MODIFY COLUMN e UInt64 CODEC(T64, LZ4) SETTINGS mutations_sync = 2;
ALTER TABLE t_codec_alter MODIFY COLUMN e String, MODIFY COLUMN e UInt64 SETTINGS mutations_sync = 2;
SELECT e, c, toTypeName(e) FROM t_codec_alter;
SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_codec_alter' ORDER BY name;

-- An invalid final codec is still rejected.
ALTER TABLE t_codec_alter MODIFY COLUMN e String; -- { serverError ILLEGAL_SYNTAX_FOR_CODEC_TYPE }

DROP TABLE t_codec_alter;
