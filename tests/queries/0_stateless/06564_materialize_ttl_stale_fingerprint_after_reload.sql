-- A part loaded while the table has no TTL does not load `ttl.txt`, so a mutation of such a part does not see
-- the rows-TTL fingerprint stored there and hardlinks the file into the new part unchanged. The same happens
-- with a server that does not know about the fingerprint. Once a TTL is back and the table is reloaded, that
-- stale fingerprint must not be trusted: the mutation changed the column the stored bounds were computed from,
-- and a metadata-only `MATERIALIZE TTL` that shifts those bounds would drop live rows.

SET mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS t_ttl_stale_fingerprint;
CREATE TABLE t_ttl_stale_fingerprint (id UInt32, d DateTime('UTC'), payload String)
ENGINE = MergeTree ORDER BY id TTL d + INTERVAL 300 DAY
SETTINGS min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0,
         min_rows_for_wide_part = 0, materialize_ttl_recalculate_only = 0;

SYSTEM STOP TTL MERGES t_ttl_stale_fingerprint;
INSERT INTO t_ttl_stale_fingerprint SELECT 1, now('UTC') - INTERVAL 100 DAY, 'live';
ALTER TABLE t_ttl_stale_fingerprint REMOVE TTL;

DETACH TABLE t_ttl_stale_fingerprint;
ATTACH TABLE t_ttl_stale_fingerprint;
SYSTEM STOP TTL MERGES t_ttl_stale_fingerprint;

ALTER TABLE t_ttl_stale_fingerprint UPDATE d = toDateTime('2100-01-01', 'UTC') WHERE 1;
ALTER TABLE t_ttl_stale_fingerprint MODIFY TTL d + INTERVAL 10 DAY SETTINGS materialize_ttl_after_modify = 0;

DETACH TABLE t_ttl_stale_fingerprint;
ATTACH TABLE t_ttl_stale_fingerprint;
SYSTEM STOP TTL MERGES t_ttl_stale_fingerprint;

SELECT id, d FROM t_ttl_stale_fingerprint;
ALTER TABLE t_ttl_stale_fingerprint MATERIALIZE TTL;
SELECT count() FROM t_ttl_stale_fingerprint;

DROP TABLE t_ttl_stale_fingerprint;

-- A mutation that keeps the fingerprint rewrites `ttl.txt` for the data of the new part, so the fingerprint
-- survives a reload and a later constant extension of the TTL still takes the metadata-only path, which
-- reads no rows.
DROP TABLE IF EXISTS t_ttl_kept_fingerprint;
CREATE TABLE t_ttl_kept_fingerprint (id UInt32, d DateTime('UTC'), payload String)
ENGINE = MergeTree ORDER BY id TTL d + INTERVAL 300 DAY
SETTINGS min_bytes_for_full_part_storage = 0, min_bytes_for_wide_part = 0,
         min_rows_for_wide_part = 0, materialize_ttl_recalculate_only = 0;

SYSTEM STOP TTL MERGES t_ttl_kept_fingerprint;
INSERT INTO t_ttl_kept_fingerprint SELECT number, toDateTime('2100-01-01 00:00:00', 'UTC'), 'live' FROM numbers(1000);
ALTER TABLE t_ttl_kept_fingerprint UPDATE payload = 'updated' WHERE 1;

DETACH TABLE t_ttl_kept_fingerprint;
ATTACH TABLE t_ttl_kept_fingerprint;
SYSTEM STOP TTL MERGES t_ttl_kept_fingerprint;

ALTER TABLE t_ttl_kept_fingerprint MODIFY TTL d + INTERVAL 400 DAY;
SELECT count(), groupUniqArray(payload) FROM t_ttl_kept_fingerprint;

SYSTEM FLUSH LOGS part_log;
SELECT argMax(read_rows, event_time_microseconds) FROM system.part_log
WHERE database = currentDatabase() AND table = 't_ttl_kept_fingerprint' AND event_type = 'MutatePart';

SELECT toTimeZone(delete_ttl_info_max, 'UTC') FROM system.parts
WHERE database = currentDatabase() AND table = 't_ttl_kept_fingerprint' AND active;

DROP TABLE t_ttl_kept_fingerprint;
