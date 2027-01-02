-- A row whose rows TTL computed to exactly the epoch never expires, so its part records the `NEVER` maximum
-- and `ttl_only_drop_parts = 1` never drops it: the expired row of the same part is kept too.
--
-- The `NEVER` maximum can also be stale: an ordinary `DELETE` copies the TTL infos without recalculating them,
-- so the part keeps it after the epoch row is gone. Such a part is not dropped by the TTL merges (a delayed
-- drop, no data loss), but `MATERIALIZE TTL` recalculates the bounds and drops it.

DROP TABLE IF EXISTS t_ttl_epoch_stale_marker;
DROP TABLE IF EXISTS t_ttl_epoch_real_marker;

CREATE TABLE t_ttl_epoch_stale_marker (id UInt32, d DateTime('UTC')) ENGINE = MergeTree ORDER BY id TTL d
    SETTINGS ttl_only_drop_parts = 1, merge_with_ttl_timeout = 0, min_bytes_for_full_part_storage = 0;
CREATE TABLE t_ttl_epoch_real_marker (id UInt32, d DateTime('UTC')) ENGINE = MergeTree ORDER BY id TTL d
    SETTINGS ttl_only_drop_parts = 1, merge_with_ttl_timeout = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO t_ttl_epoch_stale_marker VALUES (1, '1970-01-01 00:00:00'), (2, '2000-01-01 00:00:00');
INSERT INTO t_ttl_epoch_real_marker VALUES (1, '1970-01-01 00:00:00'), (2, '2000-01-01 00:00:00');

ALTER TABLE t_ttl_epoch_stale_marker DELETE WHERE id = 1 SETTINGS mutations_sync = 2;

-- The `DELETE` kept the `NEVER` maximum of the removed epoch row.
SELECT table, toUnixTimestamp(delete_ttl_info_min), toUnixTimestamp(delete_ttl_info_max)
    FROM system.parts WHERE database = currentDatabase() AND table LIKE 't_ttl_epoch_%' AND active
    ORDER BY table;

ALTER TABLE t_ttl_epoch_stale_marker MATERIALIZE TTL SETTINGS mutations_sync = 2;
ALTER TABLE t_ttl_epoch_real_marker MATERIALIZE TTL SETTINGS mutations_sync = 2;

-- The recalculated bounds of the stale part are entirely expired, so it is dropped.
SELECT count() FROM t_ttl_epoch_stale_marker;
-- The epoch row still never expires, and the part is not dropped.
SELECT id, d FROM t_ttl_epoch_real_marker ORDER BY id;

DROP TABLE t_ttl_epoch_stale_marker;
DROP TABLE t_ttl_epoch_real_marker;
