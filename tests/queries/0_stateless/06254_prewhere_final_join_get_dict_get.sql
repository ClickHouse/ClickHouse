-- A Join table and a dictionary can change while the query runs (an INSERT, a reload), so under FINAL a condition
-- reading them stays in WHERE: in PREWHERE two versions of one key could see different values
SET explain_query_plan_default = 'legacy';
SET optimize_move_to_prewhere = 1;
SET optimize_move_to_prewhere_if_final = 1;
SET query_plan_optimize_prewhere = 1;
SET allow_reorder_prewhere_conditions = 1;

CREATE TABLE t_prewhere_final_lookup (k UInt64, data String, v UInt64) ENGINE = ReplacingMergeTree(v) ORDER BY k;
INSERT INTO t_prewhere_final_lookup SELECT number, 'old', 1 FROM numbers(100);
INSERT INTO t_prewhere_final_lookup SELECT number, 'new', 2 FROM numbers(100);

CREATE TABLE j_prewhere_final_lookup (k UInt64, f UInt8) ENGINE = Join(ANY, LEFT, k);
INSERT INTO j_prewhere_final_lookup VALUES (1, 1);

CREATE TABLE src_prewhere_final_lookup (k UInt64, f UInt8) ENGINE = MergeTree ORDER BY k;
INSERT INTO src_prewhere_final_lookup VALUES (1, 1);
CREATE DICTIONARY d_prewhere_final_lookup (k UInt64, f UInt8) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'src_prewhere_final_lookup')) LIFETIME(0) LAYOUT(HASHED());

CREATE TABLE centroids_prewhere_final_lookup (cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY cid;
INSERT INTO centroids_prewhere_final_lookup VALUES (1, [0, 0]), (2, [100, 100]);
CREATE DICTIONARY c_prewhere_final_lookup (cid UInt64, vec Array(Float32)) PRIMARY KEY cid
SOURCE(CLICKHOUSE(TABLE 'centroids_prewhere_final_lookup')) LAYOUT(FLAT(MAX_ARRAY_SIZE 100000)) LIFETIME(0);

SELECT '= joinGet is not moved =';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE joinGet('j_prewhere_final_lookup', 'f', k) = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE joinGetOrNull('j_prewhere_final_lookup', 'f', k) = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE arrayExists(x -> joinGet('j_prewhere_final_lookup', 'f', x) = 1, [k])) WHERE explain LIKE '%Prewhere filter%';

SELECT '= dictionary functions are not moved =';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE dictHas('d_prewhere_final_lookup', k)) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE dictGet('d_prewhere_final_lookup', 'f', k) = 1 SETTINGS optimize_inverse_dictionary_lookup = 0) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE dictGetOrDefault('d_prewhere_final_lookup', 'f', k, 0) = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE arrayExists(x -> dictHas('d_prewhere_final_lookup', x), [k])) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE arrayExists(x -> dictHas('d_prewhere_final_lookup', x) AND x = k, [k])) WHERE explain LIKE '%Prewhere filter%';

SELECT '= assignCentroid with a dictionary is not moved, with a constant matrix it is =';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], 'c_prewhere_final_lookup') = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], toNullable('c_prewhere_final_lookup')) = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], toLowCardinality('c_prewhere_final_lookup')) = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], [[0, 0], [100, 100]]::Array(Array(Float32))) = 1) WHERE explain LIKE '%Prewhere filter%';

SELECT '= dictGet rewritten into IN a subquery is still moved =';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE dictGet('d_prewhere_final_lookup', 'f', k) = 1 SETTINGS optimize_inverse_dictionary_lookup = 1) WHERE explain LIKE '%Prewhere filter%';

SET allow_reorder_prewhere_conditions = 0;

SELECT '= joinGet is not moved (no reorder) =';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE joinGet('j_prewhere_final_lookup', 'f', k) = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE joinGetOrNull('j_prewhere_final_lookup', 'f', k) = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE arrayExists(x -> joinGet('j_prewhere_final_lookup', 'f', x) = 1, [k])) WHERE explain LIKE '%Prewhere filter%';

SELECT '= dictionary functions are not moved (no reorder) =';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE dictHas('d_prewhere_final_lookup', k)) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE dictGet('d_prewhere_final_lookup', 'f', k) = 1 SETTINGS optimize_inverse_dictionary_lookup = 0) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE dictGetOrDefault('d_prewhere_final_lookup', 'f', k, 0) = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE arrayExists(x -> dictHas('d_prewhere_final_lookup', x), [k])) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE arrayExists(x -> dictHas('d_prewhere_final_lookup', x) AND x = k, [k])) WHERE explain LIKE '%Prewhere filter%';

SELECT '= assignCentroid with a dictionary is not moved, with a constant matrix it is (no reorder) =';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], 'c_prewhere_final_lookup') = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], toNullable('c_prewhere_final_lookup')) = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], toLowCardinality('c_prewhere_final_lookup')) = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], [[0, 0], [100, 100]]::Array(Array(Float32))) = 1) WHERE explain LIKE '%Prewhere filter%';

SELECT '= dictGet rewritten into IN a subquery is still moved (no reorder) =';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE dictGet('d_prewhere_final_lookup', 'f', k) = 1 SETTINGS optimize_inverse_dictionary_lookup = 1) WHERE explain LIKE '%Prewhere filter%';

DROP DICTIONARY c_prewhere_final_lookup;
DROP TABLE centroids_prewhere_final_lookup;
DROP DICTIONARY d_prewhere_final_lookup;
DROP TABLE src_prewhere_final_lookup;
DROP TABLE j_prewhere_final_lookup;
DROP TABLE t_prewhere_final_lookup;
