-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- A projection added and modified in the same `ALTER TABLE` must not get a setting of the `Parquet` format
-- without `allow_experimental_parquet_parts`.

DROP TABLE IF EXISTS t_parquet_add_modify;

SET allow_experimental_parquet_parts = 0;
CREATE TABLE t_parquet_add_modify (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;

ALTER TABLE t_parquet_add_modify
    ADD PROJECTION p (SELECT k, v ORDER BY v),
    MODIFY PROJECTION p (SELECT k, v ORDER BY v) WITH SETTINGS (min_rows_for_parquet_part = 1); -- { serverError SUPPORT_IS_DISABLED }

SELECT count() FROM system.projections WHERE database = currentDatabase() AND table = 't_parquet_add_modify';

-- Zero does not enable the format.
ALTER TABLE t_parquet_add_modify
    ADD PROJECTION p (SELECT k, v ORDER BY v),
    MODIFY PROJECTION p (SELECT k, v ORDER BY v) WITH SETTINGS (min_rows_for_parquet_part = 0);

SET allow_experimental_parquet_parts = 1;
ALTER TABLE t_parquet_add_modify
    ADD PROJECTION p2 (SELECT k, v ORDER BY v),
    MODIFY PROJECTION p2 (SELECT k, v ORDER BY v) WITH SETTINGS (min_rows_for_parquet_part = 1);

INSERT INTO t_parquet_add_modify VALUES (1, 2);
SELECT name, part_type, rows FROM system.projection_parts
WHERE database = currentDatabase() AND table = 't_parquet_add_modify' AND active ORDER BY name;

DROP TABLE t_parquet_add_modify;
