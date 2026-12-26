-- The fast `MODIFY TTL` path does not shift valid positive TTL bounds into a range entirely before the
-- epoch: such a part is recalculated in full, so its stored bounds are exactly what the new expression produces
-- (a negative `max`, as it is stored for TTL times before 1970).
-- Those bounds are expired, so a subsequent TTL extension drops the whole part before evaluating the new TTL,
-- the same as it does for a part whose expired bounds are after 1970.

SET alter_sync = 2, mutations_sync = 2;

DROP TABLE IF EXISTS t_ttl_negative_destination;

CREATE TABLE t_ttl_negative_destination (d DateTime64(0, 'UTC')) ENGINE = MergeTree ORDER BY tuple()
    TTL d + INTERVAL 25000 DAY
    SETTINGS min_bytes_for_full_part_storage = 0, materialize_ttl_recalculate_only = 1;
SYSTEM STOP TTL MERGES t_ttl_negative_destination;
INSERT INTO t_ttl_negative_destination VALUES ('1960-01-01 00:00:00');
ALTER TABLE t_ttl_negative_destination MODIFY TTL d;

SELECT toUnixTimestamp(delete_ttl_info_max) FROM system.parts WHERE database = currentDatabase() AND table = 't_ttl_negative_destination' AND active;

ALTER TABLE t_ttl_negative_destination MODIFY SETTING materialize_ttl_recalculate_only = 0;
-- The new TTL must stay in the future even when the clock is shifted far ahead (the clock offset CI job).
ALTER TABLE t_ttl_negative_destination MODIFY TTL d + INTERVAL 100000 DAY;

SELECT count() FROM t_ttl_negative_destination;

DROP TABLE t_ttl_negative_destination;
