-- A mutation that rewrites the whole part, here a `DROP COLUMN` of a compact part or of a `Map` column, reads every column with its
-- type in the table, so it writes the column of a later `MODIFY COLUMN` with the new type, and the mutation of `MODIFY COLUMN` then
-- finds the new type in the part. The rewrite kept the projection computed with the old type, so it now rebuilds a projection that
-- computes from the column. The same holds for a column that the part does not store, here `dt` added with a `DEFAULT` after the
-- part was written: the rewrite computes it from the default with the new type and writes it. A mutation that does not rewrite the
-- whole part also writes such a column with the new type: `MATERIALIZE COLUMN`, and `MATERIALIZE INDEX` of an index that reads it.
-- `MATERIALIZE COLUMN` writes a column that the part stores, here a `MATERIALIZED` one, with the new type as well.

DROP TABLE IF EXISTS t_compact;
DROP TABLE IF EXISTS t_wide_map;
DROP TABLE IF EXISTS t_absent;
DROP TABLE IF EXISTS t_materialize_column;
DROP TABLE IF EXISTS t_materialize_index;
DROP TABLE IF EXISTS t_materialize_stored;

CREATE TABLE t_compact (id UInt64, dt DateTime('UTC'), v UInt8, PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, min_bytes_for_full_part_storage = 0;
INSERT INTO t_compact SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR, 1 FROM numbers(5);

CREATE TABLE t_wide_map (id UInt64, dt DateTime('UTC'), v Map(String, UInt8), PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_wide_map SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR, map('a', 1) FROM numbers(5);

CREATE TABLE t_absent (id UInt64, v Map(String, UInt8))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_absent SELECT number, map('a', 1) FROM numbers(5);
ALTER TABLE t_absent ADD COLUMN dt DateTime('UTC') DEFAULT toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL id HOUR;
ALTER TABLE t_absent ADD PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h);
ALTER TABLE t_absent MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;

CREATE TABLE t_materialize_column (id UInt64, v UInt8)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_materialize_column SELECT number, 1 FROM numbers(5);
ALTER TABLE t_materialize_column ADD COLUMN dt DateTime('UTC') DEFAULT toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL id HOUR;
ALTER TABLE t_materialize_column ADD PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h);
ALTER TABLE t_materialize_column MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;

CREATE TABLE t_materialize_index (id UInt64, v UInt8)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_materialize_index SELECT number, 1 FROM numbers(5);
ALTER TABLE t_materialize_index ADD COLUMN dt DateTime('UTC') DEFAULT toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL id HOUR;
ALTER TABLE t_materialize_index ADD PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h);
ALTER TABLE t_materialize_index MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_materialize_index ADD INDEX i dt TYPE minmax;

CREATE TABLE t_materialize_stored
(
    id UInt64,
    v UInt8,
    dt DateTime('UTC') MATERIALIZED toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL id HOUR,
    PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h)
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
INSERT INTO t_materialize_stored (id, v) SELECT number, 1 FROM numbers(5);

-- The `DROP COLUMN` and the `MODIFY COLUMN` are executed by separate mutations of the part.
SYSTEM STOP MERGES t_compact;
SYSTEM STOP MERGES t_wide_map;
SYSTEM STOP MERGES t_absent;
SYSTEM STOP MERGES t_materialize_column;
SYSTEM STOP MERGES t_materialize_index;
SYSTEM STOP MERGES t_materialize_stored;
ALTER TABLE t_compact DROP COLUMN v SETTINGS alter_sync = 0;
ALTER TABLE t_compact MODIFY COLUMN dt DateTime64(0, 'Asia/Tokyo') SETTINGS alter_sync = 0;
ALTER TABLE t_wide_map DROP COLUMN v SETTINGS alter_sync = 0;
ALTER TABLE t_wide_map MODIFY COLUMN dt DateTime64(0, 'Asia/Tokyo') SETTINGS alter_sync = 0;
ALTER TABLE t_absent DROP COLUMN v SETTINGS alter_sync = 0;
ALTER TABLE t_absent MODIFY COLUMN dt DateTime64(0, 'Asia/Tokyo') SETTINGS alter_sync = 0;
ALTER TABLE t_materialize_column MATERIALIZE COLUMN dt SETTINGS mutations_sync = 0;
ALTER TABLE t_materialize_column DROP COLUMN v SETTINGS alter_sync = 0;
ALTER TABLE t_materialize_column MODIFY COLUMN dt DateTime64(0, 'Asia/Tokyo') SETTINGS alter_sync = 0;
ALTER TABLE t_materialize_index MATERIALIZE INDEX i SETTINGS mutations_sync = 0;
ALTER TABLE t_materialize_index DROP COLUMN v SETTINGS alter_sync = 0;
ALTER TABLE t_materialize_index MODIFY COLUMN dt DateTime64(0, 'Asia/Tokyo') SETTINGS alter_sync = 0;
ALTER TABLE t_materialize_stored MATERIALIZE COLUMN dt SETTINGS mutations_sync = 0;
ALTER TABLE t_materialize_stored DROP COLUMN v SETTINGS alter_sync = 0;
ALTER TABLE t_materialize_stored MODIFY COLUMN dt DateTime64(0, 'Asia/Tokyo') SETTINGS alter_sync = 0;
SYSTEM START MERGES t_compact;
SYSTEM START MERGES t_wide_map;
SYSTEM START MERGES t_absent;
SYSTEM START MERGES t_materialize_column;
SYSTEM START MERGES t_materialize_index;
SYSTEM START MERGES t_materialize_stored;

-- Wait for the mutations.
ALTER TABLE t_compact MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_wide_map MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_absent MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_materialize_column MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_materialize_index MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
ALTER TABLE t_materialize_stored MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;

SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_compact GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_compact GROUP BY h ORDER BY h) SETTINGS optimize_use_projections = 0;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_wide_map GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_wide_map GROUP BY h ORDER BY h) SETTINGS optimize_use_projections = 0;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_absent GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_absent GROUP BY h ORDER BY h) SETTINGS optimize_use_projections = 0;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_materialize_column GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_materialize_column GROUP BY h ORDER BY h) SETTINGS optimize_use_projections = 0;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_materialize_index GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_materialize_index GROUP BY h ORDER BY h) SETTINGS optimize_use_projections = 0;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_materialize_stored GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_materialize_stored GROUP BY h ORDER BY h) SETTINGS optimize_use_projections = 0;

DROP TABLE t_compact;
DROP TABLE t_wide_map;
DROP TABLE t_absent;
DROP TABLE t_materialize_column;
DROP TABLE t_materialize_index;
DROP TABLE t_materialize_stored;
