-- Reads system.data_skipping_indices one row at a time (max_block_size = 1), so the
-- source stops in the middle of a database and resumes the same tables iterator on the
-- next block instead of enumerating every table in one go.
-- Expected values of the columns per docs/reference/system-tables/data_skipping_indices.mdx:
-- `type` is the index type, `type_full` the index type expression from the create
-- statement, `expr` the expression the index is calculated from, `creation` is Explicit
-- for an index that was declared in the create statement, and `granularity` the declared
-- number of granules in a block.

DROP TABLE IF EXISTS t_dsi_1;
DROP TABLE IF EXISTS t_dsi_2;
DROP TABLE IF EXISTS t_dsi_3;

-- One index per table, so every block of size 1 ends inside the table list.
-- add_minmax_index_for_numeric_columns = 0 (the default) keeps the declared index the
-- only one, so `creation` is Explicit for every row.
CREATE TABLE t_dsi_1 (a UInt64, s String, INDEX idx_a a TYPE minmax GRANULARITY 3)
ENGINE = MergeTree ORDER BY a SETTINGS add_minmax_index_for_numeric_columns = 0;

CREATE TABLE t_dsi_2 (a UInt64, s String, INDEX idx_s s TYPE set(100) GRANULARITY 2)
ENGINE = MergeTree ORDER BY a SETTINGS add_minmax_index_for_numeric_columns = 0;

CREATE TABLE t_dsi_3 (a UInt64, s String, INDEX idx_b a * 2 TYPE bloom_filter(0.01) GRANULARITY 1)
ENGINE = MergeTree ORDER BY a SETTINGS add_minmax_index_for_numeric_columns = 0;

SELECT table, name, type, type_full, expr, creation, granularity
FROM system.data_skipping_indices
WHERE database = currentDatabase()
ORDER BY table, name
SETTINGS max_block_size = 1;

-- Every index is reported exactly once, no table is visited twice while resuming.
SELECT count()
FROM system.data_skipping_indices
WHERE database = currentDatabase()
SETTINGS max_block_size = 1;

DROP TABLE t_dsi_1;
DROP TABLE t_dsi_2;
DROP TABLE t_dsi_3;
