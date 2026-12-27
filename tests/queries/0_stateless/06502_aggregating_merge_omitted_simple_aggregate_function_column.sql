-- A merge of `AggregatingMergeTree` leaves out a `SimpleAggregateFunction` column that no source part stores
-- (`skip_empty_columns_on_insert`), as a merge of `MergeTree` does, and the merged part records it as omitted.

SET optimize_on_insert = 0, mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS t_omitted_compact, t_omitted_wide, t_omitted_added, t_omitted_key, t_omitted_key_expression, t_omitted_index, t_omitted_functions, t_stored_functions;

CREATE TABLE t_omitted_compact
(
    k UInt64,
    v SimpleAggregateFunction(sum, UInt64),
    h SimpleAggregateFunction(groupArrayArray, Array(UInt64)),
    m SimpleAggregateFunction(max, UInt64)
)
ENGINE = AggregatingMergeTree ORDER BY k
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns',
    min_bytes_for_wide_part = '1Gi', min_rows_for_wide_part = 1000000000;

CREATE TABLE t_omitted_wide AS t_omitted_compact
ENGINE = AggregatingMergeTree ORDER BY k
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns',
    min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

SELECT '-- No source part stores `h` and `m`, so the merged part does not either';
INSERT INTO t_omitted_compact VALUES (1, 1, [], 0), (2, 2, [], 0);
INSERT INTO t_omitted_compact VALUES (1, 10, [], 0), (3, 3, [], 0);
INSERT INTO t_omitted_wide VALUES (1, 1, [], 0), (2, 2, [], 0);
INSERT INTO t_omitted_wide VALUES (1, 10, [], 0), (3, 3, [], 0);
OPTIMIZE TABLE t_omitted_compact FINAL;
OPTIMIZE TABLE t_omitted_wide FINAL;

SELECT table, part_type, countIf(column = 'v') AS stores_v, countIf(column = 'h') AS stores_h, countIf(column = 'm') AS stores_m
FROM system.parts_columns WHERE database = currentDatabase() AND table LIKE 't_omitted_%' AND active
GROUP BY table, name, part_type ORDER BY table;
SELECT 'compact', * FROM t_omitted_compact ORDER BY k;
SELECT 'wide', * FROM t_omitted_wide ORDER BY k;

SELECT '-- A new `DEFAULT` does not change the old rows';
ALTER TABLE t_omitted_compact MODIFY COLUMN m SimpleAggregateFunction(max, UInt64) DEFAULT 42;
ALTER TABLE t_omitted_wide MODIFY COLUMN m SimpleAggregateFunction(max, UInt64) DEFAULT 42;
SELECT 'compact', k, m FROM t_omitted_compact ORDER BY k;
SELECT 'wide', k, m FROM t_omitted_wide ORDER BY k;

SELECT '-- A source part stores `h`, and `m` has a `DEFAULT` now, so both are merged';
INSERT INTO t_omitted_compact (k, v, h) VALUES (2, 0, [7]);
INSERT INTO t_omitted_wide (k, v, h) VALUES (2, 0, [7]);
OPTIMIZE TABLE t_omitted_compact FINAL;
OPTIMIZE TABLE t_omitted_wide FINAL;

SELECT table, part_type, countIf(column = 'v') AS stores_v, countIf(column = 'h') AS stores_h, countIf(column = 'm') AS stores_m
FROM system.parts_columns WHERE database = currentDatabase() AND table LIKE 't_omitted_%' AND active
GROUP BY table, name, part_type ORDER BY table;
SELECT 'compact', * FROM t_omitted_compact ORDER BY k;
SELECT 'wide', * FROM t_omitted_wide ORDER BY k;

DROP TABLE t_omitted_compact;
DROP TABLE t_omitted_wide;

SELECT '-- A column written by a mutation is merged, a column added by `ADD COLUMN` keeps its values under a new `DEFAULT`';
CREATE TABLE t_omitted_added
(
    k UInt64,
    v SimpleAggregateFunction(sum, UInt64),
    h SimpleAggregateFunction(groupArrayArray, Array(UInt64))
)
ENGINE = AggregatingMergeTree ORDER BY k
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns',
    min_bytes_for_wide_part = '1Gi', min_rows_for_wide_part = 1000000000;

INSERT INTO t_omitted_added VALUES (1, 1, []), (2, 2, []);
INSERT INTO t_omitted_added VALUES (1, 10, []), (3, 3, []);
ALTER TABLE t_omitted_added UPDATE h = [5] WHERE k = 2;
ALTER TABLE t_omitted_added ADD COLUMN a SimpleAggregateFunction(max, UInt64);
OPTIMIZE TABLE t_omitted_added FINAL;
ALTER TABLE t_omitted_added MODIFY COLUMN a SimpleAggregateFunction(max, UInt64) DEFAULT 42;
SELECT * FROM t_omitted_added ORDER BY k;

DROP TABLE t_omitted_added;

SELECT '-- Omitted columns in the sorting key';
CREATE TABLE t_omitted_key
(
    k UInt64,
    m SimpleAggregateFunction(max, UInt64),
    v SimpleAggregateFunction(sum, UInt64)
)
ENGINE = AggregatingMergeTree ORDER BY (k, m)
SETTINGS allow_suspicious_primary_key = 1, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';

CREATE TABLE t_omitted_key_expression AS t_omitted_key
ENGINE = AggregatingMergeTree ORDER BY (k, m + 1)
SETTINGS allow_suspicious_primary_key = 1, skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';

INSERT INTO t_omitted_key VALUES (1, 0, 1), (2, 0, 2);
INSERT INTO t_omitted_key VALUES (1, 0, 10), (3, 0, 3);
INSERT INTO t_omitted_key_expression VALUES (1, 0, 1), (2, 0, 2);
INSERT INTO t_omitted_key_expression VALUES (1, 0, 10), (3, 0, 3);
OPTIMIZE TABLE t_omitted_key FINAL;
OPTIMIZE TABLE t_omitted_key_expression FINAL;
SELECT 'column', * FROM t_omitted_key WHERE m = 0 ORDER BY k;
SELECT 'expression', * FROM t_omitted_key_expression WHERE m + 1 = 1 ORDER BY k;

DROP TABLE t_omitted_key;
DROP TABLE t_omitted_key_expression;

SELECT '-- A skip index and a projection over an omitted column';
CREATE TABLE t_omitted_index
(
    k UInt64,
    v SimpleAggregateFunction(sum, UInt64),
    m SimpleAggregateFunction(max, UInt64),
    INDEX idx_m m TYPE minmax GRANULARITY 1,
    PROJECTION p_m (SELECT m, count(), sum(v) GROUP BY m)
)
ENGINE = AggregatingMergeTree ORDER BY k
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns', deduplicate_merge_projection_mode = 'rebuild';

INSERT INTO t_omitted_index VALUES (1, 1, 0), (2, 2, 0);
INSERT INTO t_omitted_index VALUES (1, 10, 0), (3, 3, 0);
OPTIMIZE TABLE t_omitted_index FINAL;
SELECT countIf(column = 'm') AS stores_m FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_omitted_index' AND active;
SELECT 'index', k, v, m FROM t_omitted_index WHERE m = 0 ORDER BY k
SETTINGS force_data_skipping_indices = 'idx_m', optimize_use_projections = 0;
SELECT 'index', count() FROM t_omitted_index WHERE m > 0
SETTINGS force_data_skipping_indices = 'idx_m', optimize_use_projections = 0;
SELECT 'projection', m, count(), sum(v) FROM t_omitted_index GROUP BY m
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, enable_parallel_replicas = 0;

DROP TABLE t_omitted_index;

SELECT '-- The merged rows are the same as when the columns are stored';
CREATE TABLE t_omitted_functions
(
    k UInt64,
    c_any SimpleAggregateFunction(any, Nullable(String)),
    c_min SimpleAggregateFunction(min, Int64),
    c_sum SimpleAggregateFunction(sum, Float64),
    c_and SimpleAggregateFunction(groupBitAnd, UInt32),
    c_map SimpleAggregateFunction(sumMap, Tuple(Array(UInt32), Array(UInt64))),
    c_array SimpleAggregateFunction(groupArrayArray, Array(String)),
    c_uniq SimpleAggregateFunction(groupUniqArrayArray, Array(UInt64))
)
ENGINE = AggregatingMergeTree ORDER BY k
SETTINGS skip_empty_columns_on_insert = 1, serialization_info_version = 'with_missing_columns';

CREATE TABLE t_stored_functions AS t_omitted_functions
ENGINE = AggregatingMergeTree ORDER BY k
SETTINGS skip_empty_columns_on_insert = 0;

INSERT INTO t_omitted_functions (k) SELECT number FROM numbers(100);
INSERT INTO t_omitted_functions (k) SELECT number % 10 FROM numbers(100);
INSERT INTO t_stored_functions (k) SELECT number FROM numbers(100);
INSERT INTO t_stored_functions (k) SELECT number % 10 FROM numbers(100);
OPTIMIZE TABLE t_omitted_functions FINAL;
OPTIMIZE TABLE t_stored_functions FINAL;

SELECT table, countIf(column LIKE 'c\\_%') AS stored_columns
FROM system.parts_columns WHERE database = currentDatabase() AND table IN ('t_omitted_functions', 't_stored_functions') AND active
GROUP BY table ORDER BY table;
SELECT count() FROM t_omitted_functions;
SELECT * FROM t_omitted_functions EXCEPT ALL SELECT * FROM t_stored_functions;
SELECT * FROM t_stored_functions EXCEPT ALL SELECT * FROM t_omitted_functions;

DROP TABLE t_omitted_functions;
DROP TABLE t_stored_functions;
