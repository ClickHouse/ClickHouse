-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- `ALTER TABLE ... REWRITE PARTS` writes the row groups of a data part in Parquet format by the current limits
-- of the table, not by the limits that the part was written with.

SET allow_experimental_parquet_parts = 1;

DROP TABLE IF EXISTS t_parquet_rewrite_rows;
DROP TABLE IF EXISTS t_parquet_rewrite_bytes;

SELECT 'rows';

CREATE TABLE t_parquet_rewrite_rows (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 10, parquet_row_group_granularity_bytes = 0;

INSERT INTO t_parquet_rewrite_rows SELECT number, number FROM numbers(10);

SELECT groupArray(rows_in_granule) FROM (SELECT rows_in_granule FROM mergeTreeIndex(currentDatabase(), t_parquet_rewrite_rows) ORDER BY mark_number);

ALTER TABLE t_parquet_rewrite_rows MODIFY SETTING parquet_row_group_granularity_rows = 3;
ALTER TABLE t_parquet_rewrite_rows REWRITE PARTS SETTINGS mutations_sync = 1;

SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_rewrite_rows' AND active;
SELECT groupArray(rows_in_granule) FROM (SELECT rows_in_granule FROM mergeTreeIndex(currentDatabase(), t_parquet_rewrite_rows) ORDER BY mark_number);
SELECT count(), sum(k), sum(v) FROM t_parquet_rewrite_rows;

-- A larger limit as well: the rows of several row groups of the source part make one row group.
ALTER TABLE t_parquet_rewrite_rows MODIFY SETTING parquet_row_group_granularity_rows = 7;
ALTER TABLE t_parquet_rewrite_rows REWRITE PARTS SETTINGS mutations_sync = 1;

SELECT groupArray(rows_in_granule) FROM (SELECT rows_in_granule FROM mergeTreeIndex(currentDatabase(), t_parquet_rewrite_rows) ORDER BY mark_number);
SELECT count(), sum(k), sum(v) FROM t_parquet_rewrite_rows;

SELECT 'bytes';

CREATE TABLE t_parquet_rewrite_bytes (k UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS min_rows_for_parquet_part = 1, parquet_row_group_granularity_rows = 1000, parquet_row_group_granularity_bytes = 0;

INSERT INTO t_parquet_rewrite_bytes SELECT number FROM numbers(10);

SELECT groupArray(rows_in_granule) FROM (SELECT rows_in_granule FROM mergeTreeIndex(currentDatabase(), t_parquet_rewrite_bytes) ORDER BY mark_number);

-- Three values of `UInt64` fit into 24 bytes, if the part has no other columns.
ALTER TABLE t_parquet_rewrite_bytes MODIFY SETTING parquet_row_group_granularity_bytes = 24;
ALTER TABLE t_parquet_rewrite_bytes REWRITE PARTS SETTINGS mutations_sync = 1;

SELECT max(rows_in_granule) <= 3, sum(rows_in_granule) FROM mergeTreeIndex(currentDatabase(), t_parquet_rewrite_bytes);
SELECT count(), sum(k) FROM t_parquet_rewrite_bytes;

DROP TABLE t_parquet_rewrite_rows;
DROP TABLE t_parquet_rewrite_bytes;
