-- `MATERIALIZE COLUMN` of a column that drives a TTL, on wide parts.

-- A row TTL only deletes rows: it resets no column, so a skip index that reads an unrelated column
-- through a computed expression or through a subcolumn must not make the command refused.
DROP TABLE IF EXISTS t_mat_row_ttl_idx;
CREATE TABLE t_mat_row_ttl_idx
(
    id UInt64,
    t Tuple(k UInt64),
    c DateTime MATERIALIZED toDateTime(2000000000),
    INDEX ix_computed (id + 1) TYPE minmax GRANULARITY 1,
    INDEX ix_subcolumn t.k TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id TTL c + INTERVAL 1 DAY
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

SYSTEM STOP TTL MERGES t_mat_row_ttl_idx;
INSERT INTO t_mat_row_ttl_idx (id, t) VALUES (1, tuple(10)), (2, tuple(20));
ALTER TABLE t_mat_row_ttl_idx MODIFY COLUMN c DateTime MATERIALIZED toDateTime(2000000010);
ALTER TABLE t_mat_row_ttl_idx MATERIALIZE COLUMN c SETTINGS mutations_sync = 2;

SELECT id, t.k, toUnixTimestamp(c) FROM t_mat_row_ttl_idx WHERE id + 1 = 3 SETTINGS force_data_skipping_indices = 'ix_computed';
SELECT id, t.k, toUnixTimestamp(c) FROM t_mat_row_ttl_idx WHERE t.k = 10 SETTINGS force_data_skipping_indices = 'ix_subcolumn';
DROP TABLE t_mat_row_ttl_idx;

-- A column TTL does reset its target, so the same index shapes over the target are still refused.
DROP TABLE IF EXISTS t_mat_col_ttl_idx;
CREATE TABLE t_mat_col_ttl_idx
(
    id UInt64,
    c DateTime MATERIALIZED toDateTime(2000000000),
    y UInt64 TTL c + INTERVAL 1 DAY,
    INDEX ix_computed (y + 1) TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_mat_col_ttl_idx (id, y) VALUES (1, 100);
ALTER TABLE t_mat_col_ttl_idx MATERIALIZE COLUMN c SETTINGS mutations_sync = 2; -- { serverError CANNOT_UPDATE_COLUMN }
DROP TABLE t_mat_col_ttl_idx;

-- An independent column TTL that reads a subcolumn: its storage parent has to be fed to the TTL
-- recalculation, otherwise `TTL_CALC` fails with `NOT_FOUND_COLUMN_IN_BLOCK`.
DROP TABLE IF EXISTS t_mat_subcolumn_ttl;
CREATE TABLE t_mat_subcolumn_ttl
(
    id UInt64,
    c DateTime MATERIALIZED toDateTime(2000000000),
    d Tuple(ts DateTime),
    y UInt64 TTL d.ts + INTERVAL 1 SECOND
)
ENGINE = MergeTree ORDER BY id
TTL c + INTERVAL 1 DAY RECOMPRESS CODEC(LZ4)
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

SYSTEM STOP TTL MERGES t_mat_subcolumn_ttl;
INSERT INTO t_mat_subcolumn_ttl (id, d, y) SELECT 1, tuple(toDateTime(2000000000)), 100;
ALTER TABLE t_mat_subcolumn_ttl MODIFY COLUMN c DateTime MATERIALIZED toDateTime(2000000010);
ALTER TABLE t_mat_subcolumn_ttl MATERIALIZE COLUMN c SETTINGS mutations_sync = 2;

SELECT id, toUnixTimestamp(c), toUnixTimestamp(d.ts), y FROM t_mat_subcolumn_ttl;
DROP TABLE t_mat_subcolumn_ttl;
