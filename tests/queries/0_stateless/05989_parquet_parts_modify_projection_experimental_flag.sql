-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- `ALTER TABLE ... MODIFY PROJECTION ... WITH SETTINGS` needs `allow_experimental_parquet_parts` to enable the `Parquet`
-- format of the parts of a projection, as `ADD PROJECTION` does. The settings that the projection already has are
-- not a change: they can be repeated without it when another setting of the projection is modified.

DROP TABLE IF EXISTS t_parquet_flag_modify;

SET allow_experimental_parquet_parts = 0;

CREATE TABLE t_parquet_flag_modify (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k;
ALTER TABLE t_parquet_flag_modify ADD PROJECTION p (SELECT k, v ORDER BY v);

ALTER TABLE t_parquet_flag_modify MODIFY PROJECTION p (SELECT k, v ORDER BY v) WITH SETTINGS (min_rows_for_parquet_part = 1); -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE t_parquet_flag_modify MODIFY PROJECTION p (SELECT k, v ORDER BY v) WITH SETTINGS (min_bytes_for_parquet_part = 1); -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE t_parquet_flag_modify MODIFY PROJECTION p (SELECT k, v ORDER BY v) WITH SETTINGS (min_level_for_parquet_part = 1); -- { serverError SUPPORT_IS_DISABLED }

-- Zero does not enable the format.
ALTER TABLE t_parquet_flag_modify MODIFY PROJECTION p (SELECT k, v ORDER BY v) WITH SETTINGS (min_rows_for_parquet_part = 0);

SET allow_experimental_parquet_parts = 1;
ALTER TABLE t_parquet_flag_modify MODIFY PROJECTION p (SELECT k, v ORDER BY v) WITH SETTINGS (min_rows_for_parquet_part = 1);

-- The projection keeps working without the setting, and its other settings can be modified.
SET allow_experimental_parquet_parts = 0;
ALTER TABLE t_parquet_flag_modify MODIFY PROJECTION p (SELECT k, v ORDER BY v) WITH SETTINGS (min_rows_for_parquet_part = 1, index_granularity = 128);

-- But another value of the setting of the format is a change.
ALTER TABLE t_parquet_flag_modify MODIFY PROJECTION p (SELECT k, v ORDER BY v) WITH SETTINGS (min_rows_for_parquet_part = 2, index_granularity = 128); -- { serverError SUPPORT_IS_DISABLED }

INSERT INTO t_parquet_flag_modify SELECT number, number FROM numbers(10);
SELECT part_type, rows FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_parquet_flag_modify' AND active;
SELECT count(), sum(k), sum(v) FROM t_parquet_flag_modify;

-- Turning the format off does not need the setting.
ALTER TABLE t_parquet_flag_modify MODIFY PROJECTION p (SELECT k, v ORDER BY v) WITH SETTINGS (min_rows_for_parquet_part = 0, index_granularity = 128);

DROP TABLE t_parquet_flag_modify;
