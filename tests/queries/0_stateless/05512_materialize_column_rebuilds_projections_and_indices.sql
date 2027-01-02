-- Tags: no-random-merge-tree-settings
-- MATERIALIZE COLUMN after changing the expression of a MATERIALIZED column must rebuild the
-- projections and skip indices that depend on it. https://github.com/ClickHouse/ClickHouse/issues/86742

SET mutations_sync = 2;
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_materialize_column_wide;
DROP TABLE IF EXISTS t_materialize_column_compact;

CREATE TABLE t_materialize_column_wide
(
    id UInt32,
    d String,
    m UInt8 MATERIALIZED match(d, 'Python'),
    INDEX idx_m m TYPE minmax GRANULARITY 1,
    PROJECTION p (SELECT id, d, m ORDER BY d)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

CREATE TABLE t_materialize_column_compact
(
    id UInt32,
    d String,
    m UInt8 MATERIALIZED match(d, 'Python'),
    INDEX idx_m m TYPE minmax GRANULARITY 1,
    PROJECTION p (SELECT id, d, m ORDER BY d)
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8, min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 0;

INSERT INTO t_materialize_column_wide (id, d) SELECT number, if(number % 10 = 0, 'python', 'other') FROM numbers(1000);
INSERT INTO t_materialize_column_compact (id, d) SELECT number, if(number % 10 = 0, 'python', 'other') FROM numbers(1000);

ALTER TABLE t_materialize_column_wide MODIFY COLUMN m UInt8 MATERIALIZED match(d, '(?i)Python');
ALTER TABLE t_materialize_column_wide MATERIALIZE COLUMN m;
ALTER TABLE t_materialize_column_compact MODIFY COLUMN m UInt8 MATERIALIZED match(d, '(?i)Python');
ALTER TABLE t_materialize_column_compact MATERIALIZE COLUMN m;

SELECT 'wide';
SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_materialize_column_wide' AND active;
SELECT count() FROM t_materialize_column_wide WHERE d = 'python' AND m = 1 SETTINGS optimize_use_projections = 0, use_skip_indexes = 0;
SELECT count() FROM t_materialize_column_wide WHERE d = 'python' AND m = 1 SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p', use_skip_indexes = 0;
SELECT count() FROM t_materialize_column_wide WHERE m = 1 SETTINGS optimize_use_projections = 0, use_skip_indexes = 0;
SELECT count() FROM t_materialize_column_wide WHERE m = 1 SETTINGS optimize_use_projections = 0, use_skip_indexes = 1, force_data_skipping_indices = 'idx_m';

SELECT 'compact';
SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_materialize_column_compact' AND active;
SELECT count() FROM t_materialize_column_compact WHERE d = 'python' AND m = 1 SETTINGS optimize_use_projections = 0, use_skip_indexes = 0;
SELECT count() FROM t_materialize_column_compact WHERE d = 'python' AND m = 1 SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p', use_skip_indexes = 0;
SELECT count() FROM t_materialize_column_compact WHERE m = 1 SETTINGS optimize_use_projections = 0, use_skip_indexes = 0;
SELECT count() FROM t_materialize_column_compact WHERE m = 1 SETTINGS optimize_use_projections = 0, use_skip_indexes = 1, force_data_skipping_indices = 'idx_m';

DROP TABLE t_materialize_column_wide;
DROP TABLE t_materialize_column_compact;

SELECT 'index over a subcolumn';
DROP TABLE IF EXISTS t_materialize_column_subcolumn;
CREATE TABLE t_materialize_column_subcolumn
(
    id UInt64,
    m Tuple(x UInt64) MATERIALIZED tuple(id),
    INDEX idx_m_x m.x TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_materialize_column_subcolumn (id) SELECT number FROM numbers(16);
ALTER TABLE t_materialize_column_subcolumn MODIFY COLUMN m Tuple(x UInt64) MATERIALIZED tuple(id + 100);
ALTER TABLE t_materialize_column_subcolumn MATERIALIZE COLUMN m;
SELECT count() FROM t_materialize_column_subcolumn WHERE m.x >= 100 SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_materialize_column_subcolumn WHERE m.x >= 100 SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'idx_m_x';

SELECT 'MATERIALIZE COLUMN with MATERIALIZE INDEX';
ALTER TABLE t_materialize_column_subcolumn ADD INDEX idx_new m.x TYPE minmax GRANULARITY 1;
ALTER TABLE t_materialize_column_subcolumn MODIFY COLUMN m Tuple(x UInt64) MATERIALIZED tuple(id + 200);
ALTER TABLE t_materialize_column_subcolumn MATERIALIZE COLUMN m, MATERIALIZE INDEX idx_new;
SELECT count() FROM t_materialize_column_subcolumn WHERE m.x >= 200 SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_materialize_column_subcolumn WHERE m.x >= 200
    SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'idx_m_x', ignore_data_skipping_indices = 'idx_new';
SELECT count() FROM t_materialize_column_subcolumn WHERE m.x >= 200
    SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'idx_new', ignore_data_skipping_indices = 'idx_m_x';
DROP TABLE t_materialize_column_subcolumn;

-- The TTL rules over the column are not run, as on master, so the mutation keeps every row. The part's TTL
-- infos are not recalculated from the new values either; that is a separate, pre-existing problem (`UPDATE` has it too).
SELECT 'rows TTL';
DROP TABLE IF EXISTS t_materialize_column_rows_ttl;
CREATE TABLE t_materialize_column_rows_ttl
(
    id UInt64,
    m DateTime MATERIALIZED toDateTime('2000-01-01 00:00:00', 'UTC')
)
ENGINE = MergeTree ORDER BY id TTL m
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SYSTEM STOP TTL MERGES t_materialize_column_rows_ttl;
INSERT INTO t_materialize_column_rows_ttl (id) SELECT number FROM numbers(16);
ALTER TABLE t_materialize_column_rows_ttl MODIFY COLUMN m DateTime MATERIALIZED toDateTime('2100-01-01 00:00:00', 'UTC');
ALTER TABLE t_materialize_column_rows_ttl MATERIALIZE COLUMN m;
SELECT count() FROM t_materialize_column_rows_ttl;
DROP TABLE t_materialize_column_rows_ttl;

SELECT 'column TTL next to a table TTL';
DROP TABLE IF EXISTS t_materialize_column_column_ttl;
CREATE TABLE t_materialize_column_column_ttl
(
    id UInt64,
    d DateTime,
    m DateTime MATERIALIZED toDateTime('2100-01-01 00:00:00', 'UTC'),
    x String TTL m
)
ENGINE = MergeTree ORDER BY id TTL d + INTERVAL 100 YEAR
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
SYSTEM STOP TTL MERGES t_materialize_column_column_ttl;
INSERT INTO t_materialize_column_column_ttl (id, d, x) SELECT number, toDateTime('2020-01-01 00:00:00', 'UTC'), 'keep' FROM numbers(16);
ALTER TABLE t_materialize_column_column_ttl MODIFY COLUMN m DateTime MATERIALIZED toDateTime('2101-01-01 00:00:00', 'UTC');
ALTER TABLE t_materialize_column_column_ttl MATERIALIZE COLUMN m;
SELECT count(), countIf(x = 'keep'), min(m) = toDateTime('2101-01-01 00:00:00', 'UTC') FROM t_materialize_column_column_ttl;
DROP TABLE t_materialize_column_column_ttl;

-- A `MATERIALIZE PROJECTION` that reads `m.x` in the same mutation must not make the index read the old `m.x`.
SELECT 'MATERIALIZE COLUMN with MATERIALIZE PROJECTION';
DROP TABLE IF EXISTS t_materialize_column_projection_subcolumn;
CREATE TABLE t_materialize_column_projection_subcolumn
(
    id UInt64,
    m Tuple(x UInt64) MATERIALIZED tuple(id),
    INDEX idx m.x TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 4;
INSERT INTO t_materialize_column_projection_subcolumn (id) SELECT number FROM numbers(16);
ALTER TABLE t_materialize_column_projection_subcolumn ADD PROJECTION p (SELECT sum(m.x));
ALTER TABLE t_materialize_column_projection_subcolumn MODIFY COLUMN m Tuple(x UInt64) MATERIALIZED tuple(id + 100);
ALTER TABLE t_materialize_column_projection_subcolumn MATERIALIZE COLUMN m, MATERIALIZE PROJECTION p;
SELECT count() FROM t_materialize_column_projection_subcolumn WHERE m.x >= 100
    SETTINGS optimize_use_projections = 0, use_skip_indexes = 0;
SELECT count() FROM t_materialize_column_projection_subcolumn WHERE m.x >= 100
    SETTINGS optimize_use_projections = 0, force_data_skipping_indices = 'idx';
ALTER TABLE t_materialize_column_projection_subcolumn MODIFY COLUMN m Tuple(x UInt64) MATERIALIZED tuple(id + 200);
ALTER TABLE t_materialize_column_projection_subcolumn MATERIALIZE PROJECTION p, MATERIALIZE COLUMN m;
SELECT count() FROM t_materialize_column_projection_subcolumn WHERE m.x >= 200
    SETTINGS optimize_use_projections = 0, use_skip_indexes = 0;
SELECT count() FROM t_materialize_column_projection_subcolumn WHERE m.x >= 200
    SETTINGS optimize_use_projections = 0, force_data_skipping_indices = 'idx';
SELECT sum(m.x) FROM t_materialize_column_projection_subcolumn SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
DROP TABLE t_materialize_column_projection_subcolumn;

-- With a `JSON` column `a` next to a `Tuple` column `a.b`, the index takes `a.b.x` from `a.b`, not from the path of `a`.
SELECT 'index over a subcolumn next to a JSON path';
DROP TABLE IF EXISTS t_materialize_column_json_prefix;
CREATE TABLE t_materialize_column_json_prefix
(
    id UInt64,
    a JSON,
    `a.b` Tuple(x UInt64) MATERIALIZED tuple(id),
    INDEX idx (a.b.x, toString(a)) TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 4;
INSERT INTO t_materialize_column_json_prefix (id, a) SELECT number, '{"b":{"x":1}}' FROM numbers(16);
ALTER TABLE t_materialize_column_json_prefix MODIFY COLUMN `a.b` Tuple(x UInt64) MATERIALIZED tuple(id + 100);
ALTER TABLE t_materialize_column_json_prefix MATERIALIZE COLUMN `a.b`;
SELECT count() FROM t_materialize_column_json_prefix WHERE a.b.x >= 100 SETTINGS use_skip_indexes = 0;
DROP TABLE t_materialize_column_json_prefix;

-- `MATERIALIZE TTL` reads the subcolumn of the TTL expression; it is taken from the rewritten column as well.
SELECT 'index over a subcolumn with MATERIALIZE TTL';
DROP TABLE IF EXISTS t_materialize_column_ttl;
CREATE TABLE t_materialize_column_ttl
(
    id UInt64,
    m Tuple(x DateTime) MATERIALIZED tuple(toDateTime('2100-01-01 00:00:00', 'UTC')),
    INDEX idx m.x TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id TTL m.x + toIntervalSecond(id)
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 4, materialize_ttl_recalculate_only = 1;
SYSTEM STOP TTL MERGES t_materialize_column_ttl;
INSERT INTO t_materialize_column_ttl (id) SELECT number FROM numbers(16);
ALTER TABLE t_materialize_column_ttl MODIFY COLUMN m Tuple(x DateTime) MATERIALIZED tuple(toDateTime('2101-01-01 00:00:00', 'UTC'));
ALTER TABLE t_materialize_column_ttl MATERIALIZE COLUMN m, MATERIALIZE TTL;
SELECT count() FROM t_materialize_column_ttl WHERE m.x >= toDateTime('2101-01-01 00:00:00', 'UTC') SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_materialize_column_ttl WHERE m.x >= toDateTime('2101-01-01 00:00:00', 'UTC') SETTINGS force_data_skipping_indices = 'idx';
ALTER TABLE t_materialize_column_ttl MODIFY COLUMN m Tuple(x DateTime) MATERIALIZED tuple(toDateTime('2102-01-01 00:00:00', 'UTC'));
ALTER TABLE t_materialize_column_ttl MATERIALIZE TTL, MATERIALIZE COLUMN m;
SELECT count() FROM t_materialize_column_ttl WHERE m.x >= toDateTime('2102-01-01 00:00:00', 'UTC') SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_materialize_column_ttl WHERE m.x >= toDateTime('2102-01-01 00:00:00', 'UTC') SETTINGS force_data_skipping_indices = 'idx';
SELECT toUnixTimestamp(min(delete_ttl_info_min)) = toUnixTimestamp(toDateTime('2102-01-01 00:00:00', 'UTC')) FROM system.parts WHERE database = currentDatabase() AND table = 't_materialize_column_ttl' AND active;
DROP TABLE t_materialize_column_ttl;

-- A projection with another input that the part does not store is kept: rebuilding it would freeze the current `DEFAULT` of that input.
SELECT 'projection with an input missing from the part';
DROP TABLE IF EXISTS t_materialize_column_projection_missing_input;
CREATE TABLE t_materialize_column_projection_missing_input (a UInt64, b UInt64, PROJECTION p (SELECT * ORDER BY b))
ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 1;
INSERT INTO t_materialize_column_projection_missing_input SELECT number, 100 - number FROM numbers(10);
ALTER TABLE t_materialize_column_projection_missing_input ADD COLUMN d UInt64 DEFAULT 500, ADD COLUMN e UInt64 DEFAULT 600;
ALTER TABLE t_materialize_column_projection_missing_input MATERIALIZE COLUMN d;
ALTER TABLE t_materialize_column_projection_missing_input MODIFY COLUMN e UInt64 DEFAULT 700;
SELECT e FROM t_materialize_column_projection_missing_input WHERE b = 95
    SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, optimize_read_in_order = 0;
SELECT d, e FROM t_materialize_column_projection_missing_input WHERE b = 95 SETTINGS optimize_use_projections = 1, optimize_read_in_order = 0;
DROP TABLE t_materialize_column_projection_missing_input;

-- Such a projection that stores the rewritten column is left out of the part: it would return the old values.
SELECT 'projection storing the column with an input missing from the part';
DROP TABLE IF EXISTS t_materialize_column_projection_stored_column;
CREATE TABLE t_materialize_column_projection_stored_column (a UInt64, b UInt64, m UInt64 MATERIALIZED a, PROJECTION p (SELECT *, m ORDER BY b))
ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 1;
INSERT INTO t_materialize_column_projection_stored_column (a, b) SELECT number, 100 - number FROM numbers(10);
ALTER TABLE t_materialize_column_projection_stored_column ADD COLUMN e UInt64 DEFAULT 600;
ALTER TABLE t_materialize_column_projection_stored_column MODIFY COLUMN m UInt64 MATERIALIZED a + 100;
ALTER TABLE t_materialize_column_projection_stored_column MATERIALIZE COLUMN m;
SELECT m FROM t_materialize_column_projection_stored_column WHERE b = 95 SETTINGS optimize_use_projections = 0;
SELECT m FROM t_materialize_column_projection_stored_column WHERE b = 95 SETTINGS optimize_use_projections = 1, optimize_read_in_order = 0;
SELECT count() FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_materialize_column_projection_stored_column' AND active;
CHECK TABLE t_materialize_column_projection_stored_column SETTINGS check_query_single_value_result = 1;
DROP TABLE t_materialize_column_projection_stored_column;

-- So is such a projection that stores an expression over the rewritten column.
SELECT 'projection storing an expression over the column with an input missing from the part';
DROP TABLE IF EXISTS t_materialize_column_projection_stored_expression;
CREATE TABLE t_materialize_column_projection_stored_expression (a UInt64, b UInt64, m UInt64 MATERIALIZED a, PROJECTION p (SELECT *, m + 1 AS v ORDER BY b))
ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0, index_granularity = 1;
INSERT INTO t_materialize_column_projection_stored_expression (a, b) SELECT number, 100 - number FROM numbers(10);
ALTER TABLE t_materialize_column_projection_stored_expression ADD COLUMN e UInt64 DEFAULT 600;
ALTER TABLE t_materialize_column_projection_stored_expression MODIFY COLUMN m UInt64 MATERIALIZED a + 100;
ALTER TABLE t_materialize_column_projection_stored_expression MATERIALIZE COLUMN m;
SELECT m + 1 FROM t_materialize_column_projection_stored_expression WHERE b = 95 SETTINGS optimize_use_projections = 0;
SELECT m + 1 FROM t_materialize_column_projection_stored_expression WHERE b = 95 SETTINGS optimize_use_projections = 1, optimize_read_in_order = 0;
SELECT count() FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_materialize_column_projection_stored_expression' AND active;
CHECK TABLE t_materialize_column_projection_stored_expression SETTINGS check_query_single_value_result = 1;
DROP TABLE t_materialize_column_projection_stored_expression;
