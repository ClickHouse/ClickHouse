-- a lightweight delete filters a projection with _part_offset, it does not build it again

SET lightweight_deletes_sync = 2;

DROP TABLE IF EXISTS t_lwd_filter_projection;

CREATE TABLE t_lwd_filter_projection
(
    id UInt64,
    v UInt64,
    PROJECTION p (SELECT id, v, _part_offset ORDER BY v)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 128, max_bytes_to_merge_at_max_space_in_pool = 1, lightweight_mutation_projection_mode = 'rebuild';

INSERT INTO t_lwd_filter_projection SELECT number, number * 7 % 1000 FROM numbers(20000);

DELETE FROM t_lwd_filter_projection WHERE id % 4 = 0;

SELECT count() FROM t_lwd_filter_projection;
SELECT count() FROM mergeTreeProjection(currentDatabase(), t_lwd_filter_projection, p);
SELECT count() FROM (SELECT id, v, _part_offset FROM t_lwd_filter_projection EXCEPT SELECT id, v, _parent_part_offset FROM mergeTreeProjection(currentDatabase(), t_lwd_filter_projection, p));
SELECT count(), sum(id) FROM t_lwd_filter_projection WHERE v = 7 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- a second delete on a part that already has a deleted mask
DELETE FROM t_lwd_filter_projection WHERE v < 100;

SELECT count() FROM t_lwd_filter_projection;
SELECT count() FROM mergeTreeProjection(currentDatabase(), t_lwd_filter_projection, p);
SELECT count() FROM (SELECT id, v, _part_offset FROM t_lwd_filter_projection EXCEPT SELECT id, v, _parent_part_offset FROM mergeTreeProjection(currentDatabase(), t_lwd_filter_projection, p));

SYSTEM FLUSH LOGS part_log;

SELECT 'time of projection calculation in each mutation';
SELECT ProfileEvents['MutateTaskProjectionsCalculationMicroseconds'] FROM system.part_log
WHERE database = currentDatabase() AND table = 't_lwd_filter_projection' AND event_type = 'MutatePart' AND error = 0
ORDER BY event_time_microseconds;

-- an update that brings deleted rows back builds the projection again
ALTER TABLE t_lwd_filter_projection UPDATE _row_exists = 1 WHERE 1 SETTINGS mutations_sync = 2;

SELECT count() FROM t_lwd_filter_projection;
SELECT count() FROM mergeTreeProjection(currentDatabase(), t_lwd_filter_projection, p);

DROP TABLE t_lwd_filter_projection;

-- a projection part that misses a column of the projection is built again
SET optimize_respect_aliases = 1;

DROP TABLE IF EXISTS t_lwd_stale_projection;

CREATE TABLE t_lwd_stale_projection
(
    a UInt64,
    b UInt64,
    d UInt64,
    c UInt64 ALIAS b + 1,
    PROJECTION p (SELECT a, c, _part_offset ORDER BY a)
)
ENGINE = MergeTree ORDER BY a
SETTINGS lightweight_mutation_projection_mode = 'rebuild';

INSERT INTO t_lwd_stale_projection (a, b, d) SELECT number, 100, 500 FROM numbers(10);

ALTER TABLE t_lwd_stale_projection MODIFY COLUMN c UInt64 ALIAS d + 1;

DELETE FROM t_lwd_stale_projection WHERE a = 0;

SELECT count(), min(d), max(d) FROM mergeTreeProjection(currentDatabase(), t_lwd_stale_projection, p);

DROP TABLE t_lwd_stale_projection;
