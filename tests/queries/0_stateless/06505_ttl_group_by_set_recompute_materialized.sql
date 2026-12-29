-- https://github.com/ClickHouse/ClickHouse/issues/147621
-- `TTL ... GROUP BY ... SET` assigns new values, so the `MATERIALIZED` columns that read them are recomputed in the aggregated rows.
-- Every `SET` below gives the same row when it is applied again: a background TTL merge may run before `OPTIMIZE`.

SET optimize_use_projections = 1, use_skip_indexes = 1;
SET parallel_replicas_local_plan = 1, parallel_replicas_support_projection = 1, optimize_aggregation_in_order = 0;

SELECT 'merge';
DROP TABLE IF EXISTS t_ttl_set_merge;
CREATE TABLE t_ttl_set_merge
(
    d Date,
    k UInt32,
    v Int64,
    m Int64 MATERIALIZED v * 2,
    INDEX idx_m m TYPE minmax GRANULARITY 1,
    PROJECTION pr (SELECT sum(v), sum(m))
)
ENGINE = MergeTree ORDER BY (d, k)
TTL d + INTERVAL 1 DAY GROUP BY d, k SET v = sum(v)
SETTINGS index_granularity = 1;

INSERT INTO t_ttl_set_merge (d, k, v) VALUES ('2020-01-01', 1, 10), ('2020-01-01', 1, 20), ('2020-01-01', 2, 30);
-- The TTL does not aggregate this row, so its explicitly inserted `m` stays.
INSERT INTO t_ttl_set_merge (d, k, v, m) SETTINGS insert_allow_materialized_columns = 1 VALUES ('2100-01-01', 3, 5, 777);
OPTIMIZE TABLE t_ttl_set_merge FINAL;

SELECT d, k, v, m FROM t_ttl_set_merge ORDER BY d, k;
SELECT sum(v), sum(m) FROM t_ttl_set_merge SETTINGS force_optimize_projection = 1;
SELECT sum(v), sum(m) FROM t_ttl_set_merge SETTINGS optimize_use_projections = 0;
SELECT k FROM t_ttl_set_merge WHERE m = 60 ORDER BY k SETTINGS force_data_skipping_indices = 'idx_m';

OPTIMIZE TABLE t_ttl_set_merge FINAL;
SELECT d, k, v, m FROM t_ttl_set_merge ORDER BY d, k;
DROP TABLE t_ttl_set_merge;

SELECT 'mutation';
DROP TABLE IF EXISTS t_ttl_set_mutation;
CREATE TABLE t_ttl_set_mutation
(
    d Date,
    k UInt32,
    v Int64,
    m Int64 MATERIALIZED v * 2,
    INDEX idx_m m TYPE minmax GRANULARITY 1,
    PROJECTION pr (SELECT sum(v), sum(m))
)
ENGINE = MergeTree ORDER BY (d, k)
SETTINGS index_granularity = 1, materialize_ttl_recalculate_only = 0;

SYSTEM STOP TTL MERGES t_ttl_set_mutation;
INSERT INTO t_ttl_set_mutation (d, k, v) VALUES ('2020-01-01', 1, 10), ('2020-01-01', 1, 20), ('2020-01-01', 2, 30);
INSERT INTO t_ttl_set_mutation (d, k, v, m) SETTINGS insert_allow_materialized_columns = 1 VALUES ('2100-01-01', 3, 5, 777);
ALTER TABLE t_ttl_set_mutation MODIFY TTL d + INTERVAL 1 DAY GROUP BY d, k SET v = sum(v)
SETTINGS materialize_ttl_after_modify = 1, mutations_sync = 2, alter_sync = 2;

SELECT d, k, v, m FROM t_ttl_set_mutation ORDER BY d, k;
SELECT sum(v), sum(m) FROM t_ttl_set_mutation SETTINGS force_optimize_projection = 1;
SELECT sum(v), sum(m) FROM t_ttl_set_mutation SETTINGS optimize_use_projections = 0;
SELECT k FROM t_ttl_set_mutation WHERE m = 60 ORDER BY k SETTINGS force_data_skipping_indices = 'idx_m';
DROP TABLE t_ttl_set_mutation;

SELECT 'chain, result types, ALIAS, subcolumn';
DROP TABLE IF EXISTS t_ttl_set_chain;
CREATE TABLE t_ttl_set_chain
(
    d Date,
    k UInt32,
    v Int64,
    t Tuple(a Int64, b Int64),
    al Int64 ALIAS v + 100,
    m1 Int64 MATERIALIZED v + 1,
    m2 Int64 MATERIALIZED m1 * 10,
    m_lc LowCardinality(String) MATERIALIZED toString(v),
    m_null Nullable(Int64) MATERIALIZED nullIf(v, 30),
    m_alias Int64 MATERIALIZED al + 1,
    m_subcolumn Int64 MATERIALIZED t.a + 1
)
ENGINE = MergeTree ORDER BY (d, k)
TTL d + INTERVAL 1 DAY GROUP BY d, k SET v = sum(v), t = tuple(sum(v), sum(v));

INSERT INTO t_ttl_set_chain (d, k, v, t) VALUES ('2020-01-01', 1, 10, (1, 1)), ('2020-01-01', 1, 20, (2, 2));
OPTIMIZE TABLE t_ttl_set_chain FINAL;
SELECT v, t, m1, m2, m_lc, m_null, m_alias, m_subcolumn FROM t_ttl_set_chain;
DROP TABLE t_ttl_set_chain;

-- `m1` and `m3` get the value that `SET` gives them, and `m2` reads that `m1`.
SELECT 'MATERIALIZED columns in SET';
DROP TABLE IF EXISTS t_ttl_set_explicit;
CREATE TABLE t_ttl_set_explicit
(
    d Date,
    k UInt32,
    v Int64,
    m1 Int64 MATERIALIZED v + 1,
    m2 Int64 MATERIALIZED m1 * 10,
    m3 Int64 MATERIALIZED v * 3
)
ENGINE = MergeTree ORDER BY (d, k)
TTL d + INTERVAL 1 DAY GROUP BY d, k SET v = sum(v), m1 = sum(m1), m3 = any(m3);

INSERT INTO t_ttl_set_explicit (d, k, v) VALUES ('2020-01-01', 1, 10), ('2020-01-01', 1, 20);
OPTIMIZE TABLE t_ttl_set_explicit FINAL;
SELECT v, m1, m2, m3 FROM t_ttl_set_explicit;
DROP TABLE t_ttl_set_explicit;

-- Recomputing a column that a table key reads would break the order of the part.
SELECT 'key column';
DROP TABLE IF EXISTS t_ttl_set_key;
CREATE TABLE t_ttl_set_key (k UInt32, ts DateTime('UTC'), day Date MATERIALIZED toDate(ts))
ENGINE = MergeTree ORDER BY (k, day)
TTL ts + INTERVAL 1 DAY GROUP BY k, day SET ts = max(ts) + INTERVAL 90 YEAR;

INSERT INTO t_ttl_set_key (k, ts) VALUES (1, '2010-01-01 01:00:00'), (1, '2010-01-01 02:00:00'), (1, '2010-01-02 03:00:00');
OPTIMIZE TABLE t_ttl_set_key FINAL;
SELECT k, ts, day FROM t_ttl_set_key ORDER BY k, day;
DROP TABLE t_ttl_set_key;

-- `v` is 0 between `SET` and its own TTL, and `m` is computed only from the value that the column TTL leaves.
SELECT 'source with a column TTL';
DROP TABLE IF EXISTS t_ttl_set_column_ttl;
CREATE TABLE t_ttl_set_column_ttl
(
    d Date,
    k UInt32,
    v Int64 DEFAULT 1 TTL d + INTERVAL 1 DAY,
    m Int64 MATERIALIZED intDiv(10, v)
)
ENGINE = MergeTree ORDER BY (d, k)
TTL d + INTERVAL 1 DAY GROUP BY d, k SET v = sum(v);

INSERT INTO t_ttl_set_column_ttl (d, k, v) VALUES ('2020-01-01', 1, 1), ('2020-01-01', 1, -1);
OPTIMIZE TABLE t_ttl_set_column_ttl FINAL;
SELECT v, m FROM t_ttl_set_column_ttl;
DROP TABLE t_ttl_set_column_ttl;

-- A merge calculates the sorting key before the TTL, so its block has a separate column `t.a` with the value from before `SET`.
-- A second TTL merge would read the new `t.a` there, so the TTL is added after the `INSERT`: `OPTIMIZE` is the first to apply it.
SELECT 'subcolumn in the sorting key';
DROP TABLE IF EXISTS t_ttl_set_key_subcolumn;
CREATE TABLE t_ttl_set_key_subcolumn
(
    d Date,
    k UInt32,
    v Int64,
    t Tuple(a Int64, b Int64),
    m Int64 MATERIALIZED t.a + 1
)
ENGINE = MergeTree PRIMARY KEY (d, k) ORDER BY (d, k, t.a);

INSERT INTO t_ttl_set_key_subcolumn (d, k, v, t) VALUES ('2020-01-01', 1, 10, (1, 1)), ('2020-01-01', 1, 20, (2, 2));
ALTER TABLE t_ttl_set_key_subcolumn
    MODIFY TTL d + INTERVAL 1 DAY GROUP BY d, k SET v = sum(v), t = tuple(sum(v), sum(v))
SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_set_key_subcolumn FINAL;
SELECT v, t, m FROM t_ttl_set_key_subcolumn;
DROP TABLE t_ttl_set_key_subcolumn;

-- `m2` also reads `w`, which has its own TTL, so it is computed after the column TTLs and not with the aggregated rows.
-- By then a sorting key column named `t.a` has its new value, but a `t.a` that a sorting key expression reads does not.
SELECT 'subcolumn in the sorting key and a column TTL';
DROP TABLE IF EXISTS t_ttl_set_key_subcolumn_column_ttl;
CREATE TABLE t_ttl_set_key_subcolumn_column_ttl
(
    d Date,
    k UInt32,
    v Int64,
    t Tuple(a Int64, b Int64),
    w Int64 DEFAULT 5,
    m Int64 MATERIALIZED t.a + 1,
    m2 Int64 MATERIALIZED t.a + w
)
ENGINE = MergeTree PRIMARY KEY (d, k) ORDER BY (d, k, t.a * 2);

INSERT INTO t_ttl_set_key_subcolumn_column_ttl (d, k, v, t, w)
VALUES ('2020-01-01', 1, 10, (1, 1), 100), ('2020-01-01', 1, 20, (2, 2), 200);
ALTER TABLE t_ttl_set_key_subcolumn_column_ttl
    MODIFY COLUMN w Int64 DEFAULT 5 TTL d + INTERVAL 1 DAY,
    MODIFY TTL d + INTERVAL 1 DAY GROUP BY d, k SET v = sum(v), t = tuple(sum(v), sum(v))
SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_set_key_subcolumn_column_ttl FINAL;
SELECT v, t, w, m, m2 FROM t_ttl_set_key_subcolumn_column_ttl;
DROP TABLE t_ttl_set_key_subcolumn_column_ttl;
