-- An erased alternative can itself hold an erased `Tuple` field, which the declared type does not
-- show: rows must be grouped by what they carry there too, so a row's answer does not depend on
-- the rows sharing its block. Each query over the whole table is followed by the same query over
-- one row, which must agree with it.

SET optimize_rewrite_array_exists_to_has = 0;

DROP TABLE IF EXISTS t_elements;
DROP TABLE IF EXISTS t_needle;
DROP TABLE IF EXISTS t_bloom_filter;

SELECT 'erased elements holding a Tuple with an erased field';
CREATE TABLE t_elements (id UInt8, a Array(Dynamic)) ENGINE = Memory;
INSERT INTO t_elements VALUES (0, [CAST(tuple(1::UInt64::Dynamic), 'Dynamic')]), (1, [CAST(tuple('x'::Dynamic), 'Dynamic')]);
SELECT id, has(a, tuple(1::UInt8::Dynamic)), indexOf(a, tuple(1::UInt8::Dynamic)), countEqual(a, tuple(1::UInt8::Dynamic)) FROM t_elements ORDER BY id;
SELECT id, has(a, tuple(1::UInt8::Dynamic)), indexOf(a, tuple(1::UInt8::Dynamic)), countEqual(a, tuple(1::UInt8::Dynamic)) FROM t_elements WHERE id = 0;

SELECT 'erased needle holding a Tuple with an erased field';
CREATE TABLE t_needle (id UInt8, d Dynamic) ENGINE = Memory;
INSERT INTO t_needle VALUES (0, CAST(tuple(1::UInt64::Dynamic), 'Dynamic')), (1, CAST(tuple('x'::Dynamic), 'Dynamic'));
SELECT id, has([tuple(1::UInt8)], d), has(materialize([tuple(1::UInt8)]), d) FROM t_needle ORDER BY id;
SELECT id, has([tuple(1::UInt8)], d), has(materialize([tuple(1::UInt8)]), d) FROM t_needle WHERE id = 0;

-- An erased needle is compared with `equals` after peeling, which can match elements whose bytes
-- differ from the constant's, so the `bloom_filter` index must not drop the granule.
SELECT 'bloom_filter with an erased needle';
CREATE TABLE t_bloom_filter (a Array(String), INDEX idx a TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_bloom_filter VALUES (['V0']);
SELECT count() FROM t_bloom_filter WHERE has(a, toFixedString('V0', 3)::Dynamic) SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_bloom_filter WHERE has(a, toFixedString('V0', 3)::Dynamic) SETTINGS use_skip_indexes = 1;
SELECT count() FROM t_bloom_filter WHERE indexOf(a, toFixedString('V0', 3)::Dynamic) != 0 SETTINGS use_skip_indexes = 1;
-- A plain needle still uses the index.
SELECT count() FROM t_bloom_filter WHERE has(a, 'V1') SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'idx';

DROP TABLE t_elements;
DROP TABLE t_needle;
DROP TABLE t_bloom_filter;
