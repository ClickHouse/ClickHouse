-- `MODIFY COLUMN` that changes only the time zone of a `DateTime` keeps the stored values, but `toHour` and the other functions
-- of the time zone return other values, so it runs the mutation that rebuilds a projection computed from the column, and still
-- none without such a projection. A column in the key keeps the order of its values, so the change is allowed for it.

DROP TABLE IF EXISTS t_tz;
DROP TABLE IF EXISTS t_tz_key;
DROP TABLE IF EXISTS t_tz_nullable;
DROP TABLE IF EXISTS t_tz_plain;
DROP TABLE IF EXISTS t_tz_rewrite;

CREATE TABLE t_tz (id UInt64, dt DateTime('UTC'), PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h))
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_tz SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR FROM numbers(5);
ALTER TABLE t_tz MODIFY COLUMN dt DateTime('Asia/Tokyo') SETTINGS mutations_sync = 2;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_tz GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_tz GROUP BY h ORDER BY h) SETTINGS optimize_use_projections = 0;

CREATE TABLE t_tz_key (id UInt64, dt DateTime('UTC'), PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h))
ENGINE = MergeTree ORDER BY dt;
INSERT INTO t_tz_key SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR FROM numbers(5);
ALTER TABLE t_tz_key MODIFY COLUMN dt DateTime('Asia/Tokyo') SETTINGS mutations_sync = 2;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_tz_key GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT count() FROM t_tz_key WHERE dt >= toDateTime('2026-01-01 11:00:00', 'Asia/Tokyo');

CREATE TABLE t_tz_nullable (id UInt64, dt Nullable(DateTime64(3, 'UTC')), PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h))
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_tz_nullable SELECT number, toDateTime64('2026-01-01 00:00:00', 3, 'UTC') + INTERVAL number HOUR FROM numbers(5);
ALTER TABLE t_tz_nullable MODIFY COLUMN dt Nullable(DateTime64(3, 'Asia/Tokyo')) SETTINGS mutations_sync = 2;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_tz_nullable GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_tz_nullable GROUP BY h ORDER BY h) SETTINGS optimize_use_projections = 0;

CREATE TABLE t_tz_plain (id UInt64, dt DateTime('UTC')) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_tz_plain SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR FROM numbers(5);
ALTER TABLE t_tz_plain MODIFY COLUMN dt DateTime('Asia/Tokyo') SETTINGS mutations_sync = 2;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_tz_plain';

-- An earlier mutation rewrites the compact part and writes `dt` with the new time zone before the mutation of the change runs.
CREATE TABLE t_tz_rewrite (id UInt64, dt DateTime('UTC'), v UInt8, PROJECTION p (SELECT toHour(dt) AS h, count() GROUP BY h))
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000, min_bytes_for_full_part_storage = 0;
INSERT INTO t_tz_rewrite SELECT number, toDateTime('2026-01-01 00:00:00', 'UTC') + INTERVAL number HOUR, 1 FROM numbers(5);
SYSTEM STOP MERGES t_tz_rewrite;
ALTER TABLE t_tz_rewrite DROP COLUMN v SETTINGS alter_sync = 0;
ALTER TABLE t_tz_rewrite MODIFY COLUMN dt DateTime('Asia/Tokyo') SETTINGS alter_sync = 0;
SYSTEM START MERGES t_tz_rewrite;
ALTER TABLE t_tz_rewrite MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_tz_rewrite GROUP BY h ORDER BY h)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT groupArray(h) FROM (SELECT toHour(dt) AS h, count() FROM t_tz_rewrite GROUP BY h ORDER BY h) SETTINGS optimize_use_projections = 0;

DROP TABLE t_tz;
DROP TABLE t_tz_key;
DROP TABLE t_tz_nullable;
DROP TABLE t_tz_plain;
DROP TABLE t_tz_rewrite;
