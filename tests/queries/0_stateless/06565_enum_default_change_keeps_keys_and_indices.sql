-- An `Enum` that gets a smaller value, and so another default, runs a mutation that rebuilds the projections. The values that the
-- parts store stay the same, so the change is allowed for a column in a key expression or in a skip index, and keeps the index.

SET mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS t_sorting_key;
DROP TABLE IF EXISTS t_partition_key;
DROP TABLE IF EXISTS t_index;
DROP TABLE IF EXISTS t_index_drop;
DROP TABLE IF EXISTS t_wrapped;

CREATE TABLE t_sorting_key (id UInt64, e Enum8('a' = 1, 'c' = 3), PROJECTION p (SELECT id, e ORDER BY id))
ENGINE = MergeTree ORDER BY toString(e) SETTINGS index_granularity = 1;
INSERT INTO t_sorting_key VALUES (1, 'a'), (2, 'c');
ALTER TABLE t_sorting_key MODIFY COLUMN e Enum8('b' = 0, 'a' = 1, 'c' = 3);
INSERT INTO t_sorting_key VALUES (3, 'b');
OPTIMIZE TABLE t_sorting_key FINAL;
SELECT 'sorting key', id, e FROM t_sorting_key WHERE toString(e) = 'c' SETTINGS force_primary_key = 1, optimize_use_projections = 0;
SELECT 'projection', groupArray(e) FROM (SELECT e FROM t_sorting_key WHERE id < 10 ORDER BY id)
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

CREATE TABLE t_partition_key (id UInt64, e Enum8('a' = 1), PROJECTION p (SELECT id, e ORDER BY id))
ENGINE = MergeTree PARTITION BY toString(e) ORDER BY id;
INSERT INTO t_partition_key VALUES (1, 'a');
ALTER TABLE t_partition_key MODIFY COLUMN e Enum8('b' = 0, 'a' = 1);
INSERT INTO t_partition_key VALUES (2, 'b');
SELECT 'partition key', _partition_value, id, e FROM t_partition_key ORDER BY id;

-- `throw` refuses a change that rewrites the column, `drop` drops its index.
CREATE TABLE t_index (id UInt64, e Enum8('a' = 1, 'c' = 3), INDEX i toString(e) TYPE set(0) GRANULARITY 1, PROJECTION p (SELECT id, e ORDER BY id))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1, alter_column_secondary_index_mode = 'throw';
INSERT INTO t_index VALUES (1, 'a'), (2, 'c');
ALTER TABLE t_index MODIFY COLUMN e Enum8('b' = 0, 'a' = 1, 'c' = 3);
SELECT 'index', id, e FROM t_index WHERE toString(e) = 'c' SETTINGS force_data_skipping_indices = 'i', max_rows_to_read = 1, optimize_use_projections = 0;

CREATE TABLE t_index_drop (id UInt64, e Enum8('a' = 1, 'c' = 3), INDEX i toString(e) TYPE set(0) GRANULARITY 1, PROJECTION p (SELECT id, e ORDER BY id))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1, alter_column_secondary_index_mode = 'drop';
INSERT INTO t_index_drop VALUES (1, 'a'), (2, 'c');
ALTER TABLE t_index_drop MODIFY COLUMN e Enum8('b' = 0, 'a' = 1, 'c' = 3);
SELECT 'index', id, e FROM t_index_drop WHERE toString(e) = 'c' SETTINGS force_data_skipping_indices = 'i', max_rows_to_read = 1, optimize_use_projections = 0;

-- The defaults of `Array` and `Nullable` do not depend on the `Enum`, so the change stays metadata-only.
CREATE TABLE t_wrapped (id UInt64, x Array(Enum8('a' = 1)), n Nullable(Enum8('a' = 1)), PROJECTION p (SELECT id, x, n ORDER BY id))
ENGINE = MergeTree ORDER BY id;
INSERT INTO t_wrapped VALUES (1, ['a'], 'a');
ALTER TABLE t_wrapped MODIFY COLUMN x Array(Enum8('b' = 0, 'a' = 1)), MODIFY COLUMN n Nullable(Enum8('b' = 0, 'a' = 1));

SELECT 'mutations', table, count() FROM system.mutations WHERE database = currentDatabase() GROUP BY table ORDER BY table;

DROP TABLE t_sorting_key;
DROP TABLE t_partition_key;
DROP TABLE t_index;
DROP TABLE t_index_drop;
DROP TABLE t_wrapped;
