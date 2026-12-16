-- The part min-max index of a partition key that reads a `Variant` column: parts must survive a reload,
-- and the index must not prune or answer `min`/`max` with the placeholder extremes of the column.
-- https://github.com/ClickHouse/ClickHouse/issues/142451

DROP TABLE IF EXISTS t_variant_partition;

CREATE TABLE t_variant_partition (d Date, v Variant(UInt64))
ENGINE = MergeTree ORDER BY d PARTITION BY (toYYYYMM(d), isNull(v));

INSERT INTO t_variant_partition VALUES ('2026-01-01', 1), ('2026-01-02', NULL), ('2026-01-03', 5);

SELECT count() FROM t_variant_partition WHERE v IS NULL;
SELECT min(v), max(v), count() FROM t_variant_partition SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;

ALTER TABLE t_variant_partition DELETE WHERE v = 5 SETTINGS mutations_sync = 2;
INSERT INTO t_variant_partition VALUES ('2026-01-04', 7);
OPTIMIZE TABLE t_variant_partition FINAL;

DETACH TABLE t_variant_partition SYNC;
ATTACH TABLE t_variant_partition;

SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_variant_partition';
SELECT d, v FROM t_variant_partition ORDER BY d;
SELECT count() FROM t_variant_partition WHERE v IS NULL;
SELECT min(v), max(v), count() FROM t_variant_partition SETTINGS optimize_use_projections = 1, optimize_use_implicit_projections = 1;

DROP TABLE t_variant_partition;

-- The `DateTime` column sorts after the `Variant` one, so its slot has no file in the part.
DROP TABLE IF EXISTS t_variant_partition_time;

CREATE TABLE t_variant_partition_time (v Variant(UInt64), z DateTime('UTC'))
ENGINE = MergeTree ORDER BY tuple() PARTITION BY (isNull(v), toYYYYMM(z));

INSERT INTO t_variant_partition_time VALUES (1, '2026-01-01 00:00:00'), (NULL, '2026-01-02 00:00:00');

DETACH TABLE t_variant_partition_time SYNC;
ATTACH TABLE t_variant_partition_time;

SELECT count() FROM t_variant_partition_time;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_variant_partition_time';
SELECT min_date, max_date, toUnixTimestamp(min_time), toUnixTimestamp(max_time) FROM system.parts
WHERE database = currentDatabase() AND table = 't_variant_partition_time' AND active ORDER BY name;

DROP TABLE t_variant_partition_time;

-- The same for a `Date` column.
DROP TABLE IF EXISTS t_variant_partition_date;

CREATE TABLE t_variant_partition_date (v Variant(UInt64), z Date)
ENGINE = MergeTree ORDER BY tuple() PARTITION BY (isNull(v), toYYYYMM(z));

INSERT INTO t_variant_partition_date VALUES (1, '2026-01-01'), (NULL, '2026-01-02');

DETACH TABLE t_variant_partition_date SYNC;
ATTACH TABLE t_variant_partition_date;

SELECT count() FROM t_variant_partition_date;
SELECT count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 't_variant_partition_date';
SELECT min_date, max_date, toUnixTimestamp(min_time), toUnixTimestamp(max_time) FROM system.parts
WHERE database = currentDatabase() AND table = 't_variant_partition_date' AND active ORDER BY name;

DROP TABLE t_variant_partition_date;
