-- A mutation that rewrites the whole part, here a `DROP COLUMN` of a compact part or of a `Map` column, reads every column with its
-- type in the table, so it writes the column of a later `MODIFY COLUMN` with the new type, and the mutation of `MODIFY COLUMN` then
-- finds the new type in the part. The rewrite kept the projection computed with the old type, so it now rebuilds a projection that
-- computes from the column.

DROP TABLE IF EXISTS t_compact;
DROP TABLE IF EXISTS t_wide_map;

CREATE TABLE t_compact (id UInt64, dt DateTime('UTC'), v UInt8, PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, min_bytes_for_full_part_storage = 0;
INSERT INTO t_compact SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR, 1 FROM numbers(5);

CREATE TABLE t_wide_map (id UInt64, dt DateTime('UTC'), v Map(String, UInt8), PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_wide_map SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR, map('a', 1) FROM numbers(5);

-- The `DROP COLUMN` and the `MODIFY COLUMN` are executed by separate mutations of the part.
SYSTEM STOP MERGES t_compact;
SYSTEM STOP MERGES t_wide_map;
ALTER TABLE t_compact DROP COLUMN v SETTINGS alter_sync = 0;
ALTER TABLE t_compact MODIFY COLUMN dt DateTime64(0, 'Asia/Tokyo') SETTINGS alter_sync = 0;
ALTER TABLE t_wide_map DROP COLUMN v SETTINGS alter_sync = 0;
ALTER TABLE t_wide_map MODIFY COLUMN dt DateTime64(0, 'Asia/Tokyo') SETTINGS alter_sync = 0;
SYSTEM START MERGES t_compact;
SYSTEM START MERGES t_wide_map;

-- Wait for the mutations.
ALTER TABLE t_compact MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_wide_map MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;

SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_compact GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_compact GROUP BY h ORDER BY h) SETTINGS optimize_use_projections = 0;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_wide_map GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_wide_map GROUP BY h ORDER BY h) SETTINGS optimize_use_projections = 0;

DROP TABLE t_compact;
DROP TABLE t_wide_map;
