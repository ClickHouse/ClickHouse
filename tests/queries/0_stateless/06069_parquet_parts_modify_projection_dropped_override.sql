-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- `ALTER TABLE ... MODIFY PROJECTION` replaces the whole `WITH SETTINGS` list of the projection. When it drops an override
-- of a setting of the `Parquet` format, the projection inherits the value of the table, which needs
-- `allow_experimental_parquet_parts` if it enables the format.

DROP TABLE IF EXISTS t_parquet_dropped_override;

SET allow_experimental_parquet_parts = 1;
CREATE TABLE t_parquet_dropped_override (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS min_rows_for_parquet_part = 1, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;
ALTER TABLE t_parquet_dropped_override ADD PROJECTION p (SELECT k, v ORDER BY v) WITH SETTINGS (min_rows_for_parquet_part = 0);

SET allow_experimental_parquet_parts = 0;
ALTER TABLE t_parquet_dropped_override MODIFY PROJECTION p (SELECT k, v ORDER BY v) WITH SETTINGS (index_granularity = 128); -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE t_parquet_dropped_override MODIFY PROJECTION p (SELECT k, v ORDER BY v); -- { serverError SUPPORT_IS_DISABLED }

-- Keeping the override is not a change.
ALTER TABLE t_parquet_dropped_override MODIFY PROJECTION p (SELECT k, v ORDER BY v) WITH SETTINGS (min_rows_for_parquet_part = 0, index_granularity = 128);

INSERT INTO t_parquet_dropped_override SELECT number, number FROM numbers(10);
SELECT 'table', part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_dropped_override' AND active;
SELECT 'projection', part_type FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_parquet_dropped_override' AND active;

-- With the setting, the override can be dropped.
SET allow_experimental_parquet_parts = 1;
ALTER TABLE t_parquet_dropped_override MODIFY PROJECTION p (SELECT k, v ORDER BY v) WITH SETTINGS (index_granularity = 128);

DROP TABLE t_parquet_dropped_override;
