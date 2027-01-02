-- The rows-TTL fingerprint in `ttl.txt` is bound to the data files of the part, but equal bytes can have
-- another meaning after a type conversion that keeps them as is: `DateTime` (seconds) to `UInt32` to
-- `Date32` (days). A part loaded while the table has no TTL does not load `ttl.txt`, so such mutations
-- hardlink the stale fingerprint. Once the TTL is back, a metadata-only `MATERIALIZE TTL` must not shift
-- the stale bounds and drop the live row.

SET mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS t_ttl_type_change;
CREATE TABLE t_ttl_type_change (id UInt32, d DateTime('UTC'))
ENGINE = MergeTree ORDER BY id TTL d + INTERVAL 30000 DAY
SETTINGS min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
         materialize_ttl_recalculate_only = 0, auto_statistics_types = '', default_compression_codec = 'NONE';

SYSTEM STOP TTL MERGES t_ttl_type_change;
-- 47482 seconds since the epoch, which is 2100-01-01 as a number of days.
INSERT INTO t_ttl_type_change VALUES (1, '1970-01-01 13:11:22');
ALTER TABLE t_ttl_type_change REMOVE TTL;

DETACH TABLE t_ttl_type_change;
ATTACH TABLE t_ttl_type_change;

ALTER TABLE t_ttl_type_change MODIFY COLUMN d UInt32;
ALTER TABLE t_ttl_type_change UPDATE d = d WHERE 1;
ALTER TABLE t_ttl_type_change MODIFY COLUMN d Date32;
ALTER TABLE t_ttl_type_change MODIFY TTL d + INTERVAL 10 DAY SETTINGS materialize_ttl_after_modify = 0;

DETACH TABLE t_ttl_type_change;
ATTACH TABLE t_ttl_type_change;
SYSTEM STOP TTL MERGES t_ttl_type_change;

SELECT id, d FROM t_ttl_type_change;
ALTER TABLE t_ttl_type_change MATERIALIZE TTL;
SELECT count() FROM t_ttl_type_change;

DROP TABLE t_ttl_type_change;
