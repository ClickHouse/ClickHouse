-- Tags: no-parallel
-- `_partition_value` read through a projection after an ALTER run with another
-- value of a type-changing setting must keep the table's (global-context) type.
-- Regression test for https://github.com/ClickHouse/ClickHouse/issues/144447

DROP TABLE IF EXISTS t_proj_partition_value;

SET to_start_of_interval_preserves_argument_type = 1;

CREATE TABLE t_proj_partition_value (ts DateTime('UTC'), id Int32, b UInt32, PROJECTION p (SELECT b, id ORDER BY b))
ENGINE = MergeTree PARTITION BY (toStartOfInterval(ts, INTERVAL 1 MONTH), id % 2) ORDER BY ts;

INSERT INTO t_proj_partition_value VALUES ('2024-03-15 10:00:00', 1, 10);

ALTER TABLE t_proj_partition_value ADD COLUMN c UInt8 SETTINGS to_start_of_interval_preserves_argument_type = 0;

SELECT b, _partition_value FROM t_proj_partition_value WHERE b = 10 ORDER BY b
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

SELECT b FROM t_proj_partition_value WHERE b = 10 AND _partition_value.1 = toDateTime('2024-03-01 00:00:00', 'UTC') ORDER BY b
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_proj_partition_value;
