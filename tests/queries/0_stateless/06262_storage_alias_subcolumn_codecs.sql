-- An `Alias` table forwards the codec of a subcolumn to its target, the same as on the target directly.

DROP TABLE IF EXISTS t_alias_subcolumn_codecs_alias;
DROP TABLE IF EXISTS t_alias_subcolumn_codecs;

SET enable_subcolumn_codecs = 1;

CREATE TABLE t_alias_subcolumn_codecs
(
    x UInt64,
    p Tuple(a UInt64, b UInt64),
    CODEC p.a (Delta, LZ4)
)
ENGINE = MergeTree ORDER BY x;
CREATE TABLE t_alias_subcolumn_codecs_alias ENGINE = Alias('t_alias_subcolumn_codecs');

ALTER TABLE t_alias_subcolumn_codecs_alias MODIFY COLUMN p.b CODEC(ZSTD(1));
ALTER TABLE t_alias_subcolumn_codecs_alias MODIFY COLUMN p.a REMOVE CODEC;
SELECT replaceRegexpOne(create_table_query, ' SETTINGS .*$', '') FROM system.tables WHERE database = currentDatabase() AND name = 't_alias_subcolumn_codecs';

-- Removing a codec does not need the setting.
SET enable_subcolumn_codecs = 0;
ALTER TABLE t_alias_subcolumn_codecs_alias MODIFY COLUMN p.b REMOVE CODEC;
SELECT replaceRegexpOne(create_table_query, ' SETTINGS .*$', '') FROM system.tables WHERE database = currentDatabase() AND name = 't_alias_subcolumn_codecs';

DROP TABLE t_alias_subcolumn_codecs_alias;
DROP TABLE t_alias_subcolumn_codecs;
