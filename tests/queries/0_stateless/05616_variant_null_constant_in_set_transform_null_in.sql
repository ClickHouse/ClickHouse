-- A constant IN set keeps a NULL member for a key type that can hold NULL (Variant, LowCardinality(Nullable)) under transform_null_in = 1, like the subquery-built set.

SET transform_null_in = 1;

SELECT 'A in_null', CAST(NULL, 'Variant(UInt64, String)') IN (NULL);
SELECT 'A in_null_scalar', CAST(NULL, 'Variant(UInt64, String)') IN NULL;
SELECT 'A in_null_1', CAST(NULL, 'Variant(UInt64, String)') IN (NULL, 1);
SELECT 'A in_array', CAST(NULL, 'Variant(UInt64, String)') IN [NULL, 1];
SELECT 'A in_str_null', CAST(NULL, 'Variant(UInt64, String)') IN ('abc', NULL);
SELECT 'A in_variant_null', CAST(NULL, 'Variant(UInt64, String)') IN (CAST(NULL, 'Variant(UInt64, String)'));
SELECT 'A not_in_null_1', CAST(NULL, 'Variant(UInt64, String)') NOT IN (NULL, 1);
SELECT 'A materialized', materialize(CAST(NULL, 'Variant(UInt64, String)')) IN (NULL, 1);
SELECT 'A nullIn', nullIn(CAST(NULL, 'Variant(UInt64, String)'), (NULL, 1));
SELECT 'A notNullIn', notNullIn(CAST(NULL, 'Variant(UInt64, String)'), (NULL, 1));
SELECT 'A ctl_in_1', CAST(NULL, 'Variant(UInt64, String)') IN (1);
SELECT 'A ctl_1_in', CAST(1::UInt64, 'Variant(UInt64, String)') IN (NULL, 1);
SELECT 'A ctl_2_in', CAST(2::UInt64, 'Variant(UInt64, String)') IN (NULL, 1);
SELECT 'A ctl_str_in', CAST('abc', 'Variant(UInt64, String)') IN ('abc', NULL);
SELECT 'A ctl_nullable', CAST(NULL, 'Nullable(UInt64)') IN (NULL);
SELECT 'A ctl_uint_0', 0::UInt64 IN (NULL);
SELECT 'A ctl_uint_1', 1::UInt64 IN (NULL, 1);

DROP TABLE IF EXISTS t_mem;
DROP TABLE IF EXISTS t_mt;
CREATE TABLE t_mem (id UInt8, v Variant(UInt64, String)) ENGINE = Memory;
CREATE TABLE t_mt (id UInt8, v Variant(UInt64, String), INDEX i_set v TYPE set(0) GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_mem VALUES (1, NULL), (2, 1), (3, 'abc'), (4, 2);
INSERT INTO t_mt VALUES (1, NULL), (2, 1), (3, 'abc'), (4, 2);

SELECT 'B mem_in', groupArray(id) FROM (SELECT id FROM t_mem WHERE v IN (NULL, 1) ORDER BY id);
SELECT 'B mem_not_in', groupArray(id) FROM (SELECT id FROM t_mem WHERE v NOT IN (NULL, 1) ORDER BY id);
SELECT 'B mem_in_array', groupArray(id) FROM (SELECT id FROM t_mem WHERE v IN [NULL, 1] ORDER BY id);
SELECT 'B mem_in_subquery', groupArray(id) FROM (SELECT id FROM t_mem WHERE v IN (SELECT CAST(NULL, 'Variant(UInt64, String)') UNION ALL SELECT CAST(1::UInt64, 'Variant(UInt64, String)')) ORDER BY id);
SELECT 'B mt_in', groupArray(id) FROM (SELECT id FROM t_mt WHERE v IN (NULL, 1) ORDER BY id);
SELECT 'B mt_in_no_skip_index', groupArray(id) FROM (SELECT id FROM t_mt WHERE v IN (NULL, 1) ORDER BY id) SETTINGS use_skip_indexes = 0;
SELECT 'B mt_not_in', groupArray(id) FROM (SELECT id FROM t_mt WHERE v NOT IN (NULL, 1) ORDER BY id);
SELECT 'B mt_in_array', groupArray(id) FROM (SELECT id FROM t_mt WHERE v IN [NULL, 1] ORDER BY id);
SELECT 'B mt_in_subquery', groupArray(id) FROM (SELECT id FROM t_mt WHERE v IN (SELECT CAST(NULL, 'Variant(UInt64, String)') UNION ALL SELECT CAST(1::UInt64, 'Variant(UInt64, String)')) ORDER BY id);

SELECT 'C tuple', (CAST(NULL, 'Variant(UInt64, String)'), 1) IN ((NULL, 1), (2, 2));
SELECT 'C array', (CAST(NULL, 'Variant(UInt64, String)'), 1) IN [(NULL, 1), (2, 2)];
SELECT 'C other_key', (CAST(NULL, 'Variant(UInt64, String)'), 2) IN ((NULL, 1), (2, 2));
SELECT 'C table', groupArray(id) FROM (SELECT id FROM t_mem WHERE (v, id) IN ((NULL, 1), (1, 2)) ORDER BY id);
SELECT 'C ctl_nullable', (CAST(NULL, 'Nullable(UInt64)'), 1) IN ((NULL, 1), (2, 2));

SELECT 'D field', CAST((NULL, 1), 'Nullable(Tuple(Variant(UInt64, String), UInt8))') IN ((NULL, 1), (2, 2));
SELECT 'D fields', CAST((NULL, NULL), 'Nullable(Tuple(Variant(UInt64, String), Variant(UInt64, String)))') IN ((NULL, NULL), (1, 1));
SELECT 'D single_field', CAST(tuple(NULL), 'Nullable(Tuple(Variant(UInt64, String)))') IN (tuple(NULL), tuple('a'));
SELECT 'D single_lc_field', CAST(tuple(NULL), 'Nullable(Tuple(LowCardinality(Nullable(String))))') IN (tuple(NULL), tuple('a'));
SELECT 'D literal_variants', CAST((NULL, NULL), 'Nullable(Tuple(Variant(UInt64, String), Variant(UInt64, String)))') IN (NULL, NULL);
SELECT 'D literal_variant_nullable', CAST((NULL, NULL), 'Nullable(Tuple(Variant(UInt64, String), Nullable(UInt64)))') IN (NULL, NULL);
SELECT 'D literal_lc', CAST((NULL, NULL), 'Nullable(Tuple(LowCardinality(Nullable(String)), LowCardinality(Nullable(String))))') IN (NULL, NULL);
SELECT 'D ctl_literal_nullable', CAST((NULL, NULL), 'Nullable(Tuple(Nullable(UInt64), Nullable(UInt64)))') IN (NULL, NULL);
SELECT 'D ctl_outer_null', CAST(NULL, 'Nullable(Tuple(Variant(UInt64, String), Variant(UInt64, String)))') IN (NULL, NULL);

-- With transform_null_in = 0 a Variant keeps its NULL member as well, as the set built from a subquery does.
SET transform_null_in = 0;

SELECT 'E tuple', (CAST(NULL, 'Variant(UInt64, String)'), 1) IN ((NULL, 1), (2, 2));
SELECT 'E array', (CAST(NULL, 'Variant(UInt64, String)'), 1) IN [(NULL, 1), (2, 2)];
SELECT 'E not_in', (CAST(NULL, 'Variant(UInt64, String)'), 1) NOT IN ((NULL, 1), (2, 2));
SELECT 'E other_key', (CAST(NULL, 'Variant(UInt64, String)'), 2) IN ((NULL, 1), (2, 2));
SELECT 'E subquery', (CAST(NULL, 'Variant(UInt64, String)'), 1) IN (SELECT CAST(NULL, 'Variant(UInt64, String)'), 1);
SELECT 'E table', groupArray(id) FROM (SELECT id FROM t_mem WHERE (v, id) IN ((NULL, 1), (1, 2)) ORDER BY id);
SELECT 'E table_not_in', groupArray(id) FROM (SELECT id FROM t_mem WHERE (v, id) NOT IN ((NULL, 1), (1, 2)) ORDER BY id);
SELECT 'E table_subquery', groupArray(id) FROM (SELECT id FROM t_mem WHERE (v, id) IN (SELECT v, id FROM t_mem WHERE id <= 2) ORDER BY id);
SELECT 'E mt', groupArray(id) FROM (SELECT id FROM t_mt WHERE (v, id) IN ((NULL, 1), (1, 2)) ORDER BY id);
SELECT 'E mt_nullIn', groupArray(id) FROM (SELECT id FROM t_mt WHERE nullIn(v, (NULL, 1)) ORDER BY id) SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 0;
SELECT 'E mt_nullIn_no_skip_index', groupArray(id) FROM (SELECT id FROM t_mt WHERE nullIn(v, (NULL, 1)) ORDER BY id) SETTINGS use_skip_indexes = 0;
SELECT 'E mt_nullIn_uses_i_set', count() > 0 FROM (EXPLAIN indexes = 1 SELECT id FROM t_mt WHERE nullIn(v, (NULL, 1)) SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 0) WHERE explain ILIKE '%i_set%';
SELECT 'E mt_subquery', groupArray(id) FROM (SELECT id FROM t_mt WHERE (v, id) IN (SELECT v, id FROM t_mem WHERE id <= 2) ORDER BY id);
SELECT 'E nullIn', nullIn(CAST(NULL, 'Variant(UInt64, String)'), (NULL, 1));
SELECT 'E notNullIn', notNullIn(CAST(NULL, 'Variant(UInt64, String)'), (NULL, 1));
SELECT 'E nullIn_subquery', nullIn(CAST(NULL, 'Variant(UInt64, String)'), (SELECT CAST(NULL, 'Variant(UInt64, String)')));
SELECT 'E mem_nullIn', groupArray(id) FROM (SELECT id FROM t_mem WHERE nullIn(v, (NULL, 1)) ORDER BY id);
SELECT 'E in_null', CAST(NULL, 'Variant(UInt64, String)') IN (NULL, 1);
SELECT 'E mem_in', groupArray(id) FROM (SELECT id FROM t_mem WHERE v IN (NULL, 1) ORDER BY id);
SELECT 'E mem_not_in', groupArray(id) FROM (SELECT id FROM t_mem WHERE v NOT IN (NULL, 1) ORDER BY id);
SELECT 'E ctl_nullable', (CAST(NULL, 'Nullable(UInt64)'), 1) IN ((NULL, 1), (2, 2));
SELECT 'E ctl_nullable_subquery', (CAST(NULL, 'Nullable(UInt64)'), 1) IN (SELECT CAST(NULL, 'Nullable(UInt64)'), 1);
SELECT 'E ctl_lc_nullable', (CAST(NULL, 'LowCardinality(Nullable(String))'), 1) IN ((NULL, 1), ('a', 2));
SELECT 'E ctl_nullable_nullIn', nullIn(CAST(NULL, 'Nullable(UInt64)'), (NULL, 1));
SELECT 'E ctl_1', (CAST(1::UInt64, 'Variant(UInt64, String)'), 2) IN ((NULL, 1), (1, 2));
SELECT 'E nonconst', (v, 1) IN ((w, 1), (CAST(2::UInt64, 'Variant(UInt64, String)'), 2)) FROM (SELECT materialize(CAST(NULL, 'Variant(UInt64, String)')) AS v, materialize(CAST(NULL, 'Variant(UInt64, String)')) AS w);
SELECT 'E nonconst_not_in', (v, 1) NOT IN ((w, 1), (CAST(2::UInt64, 'Variant(UInt64, String)'), 2)) FROM (SELECT materialize(CAST(NULL, 'Variant(UInt64, String)')) AS v, materialize(CAST(NULL, 'Variant(UInt64, String)')) AS w);
SELECT 'E nonconst_table', groupArray(id) FROM (SELECT id FROM t_mem WHERE (v, id) IN ((materialize(CAST(NULL, 'Variant(UInt64, String)')), 1), (CAST(1::UInt64, 'Variant(UInt64, String)'), 2)) ORDER BY id);
SELECT 'E nonconst_ctl_nullable', (n, 1) IN ((m, 1), (toNullable(2::UInt64), 2)) FROM (SELECT materialize(CAST(NULL, 'Nullable(UInt64)')) AS n, materialize(CAST(NULL, 'Nullable(UInt64)')) AS m);
SELECT 'E nonconst_dynamic', (d, 1) IN ((e, 1), (CAST(2::UInt64, 'Dynamic'), 2)) FROM (SELECT materialize(CAST(NULL, 'Dynamic')) AS d, materialize(CAST(NULL, 'Dynamic')) AS e);
SELECT 'E nonconst_dynamic_not_in', (d, 1) NOT IN ((e, 1), (CAST(2::UInt64, 'Dynamic'), 2)) FROM (SELECT materialize(CAST(NULL, 'Dynamic')) AS d, materialize(CAST(NULL, 'Dynamic')) AS e);

DROP TABLE IF EXISTS t_mut;
CREATE TABLE t_mut (id UInt8, v Variant(UInt64, String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_mut VALUES (1, NULL), (2, 1), (3, 'abc'), (4, 2);
ALTER TABLE t_mut DELETE WHERE (v, id) IN ((materialize(CAST(NULL, 'Variant(UInt64, String)')), 1), (CAST(1::UInt64, 'Variant(UInt64, String)'), 2)) SETTINGS mutations_sync = 2;
SELECT 'E nonconst_mutation', groupArray(id) FROM (SELECT id FROM t_mut ORDER BY id);
DROP TABLE t_mut;

DROP TABLE IF EXISTS t_ttl;
CREATE TABLE t_ttl (id UInt8, d Date, v Variant(UInt64, String), w Variant(UInt64, String)) ENGINE = MergeTree ORDER BY id TTL d + INTERVAL 1 DAY DELETE WHERE (v, id) IN ((w, 1), (CAST(1::UInt64, 'Variant(UInt64, String)'), 2));
INSERT INTO t_ttl VALUES (1, '2000-01-01', NULL, NULL), (2, '2000-01-01', 1, 5), (3, '2000-01-01', 'abc', NULL), (4, '2000-01-01', 2, 2);
OPTIMIZE TABLE t_ttl FINAL;
SELECT 'E nonconst_ttl', groupArray(id) FROM (SELECT id FROM t_ttl ORDER BY id);
DROP TABLE t_ttl;

DROP TABLE t_mem;
DROP TABLE t_mt;
