-- A Join table and a dictionary can change while the query runs (an INSERT, a reload), so a condition reading them
-- stays in WHERE under FINAL (in PREWHERE two versions of one key could see different values) and in HAVING
-- (below the aggregation two rows of one group could see different values)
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

SELECT '= assignCentroid with a dictionary is not moved =';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], 'c_prewhere_final_lookup') = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], toNullable('c_prewhere_final_lookup')) = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], toLowCardinality('c_prewhere_final_lookup')) = 1) WHERE explain LIKE '%Prewhere filter%';

SELECT '= assignCentroid with a constant matrix is still moved =';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], [[0, 0], [100, 100]]) = 1) WHERE explain LIKE '%Prewhere filter%';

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

SELECT '= assignCentroid with a dictionary is not moved (no reorder) =';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], 'c_prewhere_final_lookup') = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], toNullable('c_prewhere_final_lookup')) = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], toLowCardinality('c_prewhere_final_lookup')) = 1) WHERE explain LIKE '%Prewhere filter%';

SELECT '= assignCentroid with a constant matrix is still moved (no reorder) =';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE assignCentroid([toFloat32(k), toFloat32(k)], [[0, 0], [100, 100]]) = 1) WHERE explain LIKE '%Prewhere filter%';

SELECT '= dictGet rewritten into IN a subquery is still moved (no reorder) =';
SELECT count() > 0 FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE dictGet('d_prewhere_final_lookup', 'f', k) = 1 SETTINGS optimize_inverse_dictionary_lookup = 1) WHERE explain LIKE '%Prewhere filter%';

SELECT '= typed, hierarchical dictionary functions and dictGetKeys are not moved =';
CREATE TABLE h_src_prewhere_final_lookup (k UInt64, parent UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO h_src_prewhere_final_lookup VALUES (1, 0), (2, 1);
CREATE DICTIONARY h_prewhere_final_lookup (k UInt64, parent UInt64 HIERARCHICAL) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'h_src_prewhere_final_lookup')) LIFETIME(0) LAYOUT(HASHED());
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE dictGetUInt8('d_prewhere_final_lookup', 'f', k) = 1 SETTINGS optimize_inverse_dictionary_lookup = 0) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE dictGetOrNull('d_prewhere_final_lookup', 'f', k) = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE has(dictGetHierarchy('h_prewhere_final_lookup', k), 1)) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE dictGetRoot('h_prewhere_final_lookup', k) = 1) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE dictIsIn('h_prewhere_final_lookup', k, 1)) WHERE explain LIKE '%Prewhere filter%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT * FROM t_prewhere_final_lookup FINAL WHERE has(dictGetKeys('d_prewhere_final_lookup', 'f', toUInt8(k % 2)), 1)) WHERE explain LIKE '%Prewhere filter%';
DROP DICTIONARY h_prewhere_final_lookup;
DROP TABLE h_src_prewhere_final_lookup;

SELECT '= a HAVING condition with joinGet or a dictionary function stays above the aggregation =';
SET query_plan_filter_push_down = 1;
SELECT lookup, position_of_lookup > 0 AND position_of_lookup < position_of_aggregation FROM
(
    SELECT lookup, arrayFirstIndex(x -> x LIKE '%' || lookup || '%', plan) AS position_of_lookup, arrayFirstIndex(x -> x LIKE '%Aggregating%', plan) AS position_of_aggregation
    FROM
    (
        SELECT 'joinGet' AS lookup, groupArray(explain) AS plan
        FROM (EXPLAIN actions = 1 SELECT count() FROM t_prewhere_final_lookup GROUP BY k HAVING joinGet('j_prewhere_final_lookup', 'f', k) = 1)
        UNION ALL
        SELECT 'dictHas', groupArray(explain)
        FROM (EXPLAIN actions = 1 SELECT count() FROM t_prewhere_final_lookup GROUP BY k HAVING dictHas('d_prewhere_final_lookup', k))
        UNION ALL
        SELECT 'dictGet', groupArray(explain)
        FROM (EXPLAIN actions = 1 SELECT count() FROM t_prewhere_final_lookup GROUP BY k HAVING dictGet('d_prewhere_final_lookup', 'f', k) = 1 SETTINGS optimize_inverse_dictionary_lookup = 0)
        UNION ALL
        SELECT 'greater', groupArray(explain)
        FROM (EXPLAIN actions = 1 SELECT count() FROM t_prewhere_final_lookup GROUP BY k HAVING k > 5)
    )
)
ORDER BY lookup;

SELECT '= the same condition in HAVING without an aggregate function =';
SELECT count() FROM numbers(2) HAVING assignCentroid([toUInt8(number)], [[0], [1]]) = 0 SETTINGS analyzer_compatibility_allow_non_aggregate_in_having = 1;
SELECT count() FROM numbers(2) HAVING assignCentroid(CAST([toUInt8(number)], 'Dynamic'), [[0], [1]]) = 0 SETTINGS analyzer_compatibility_allow_non_aggregate_in_having = 1;
SELECT count() FROM numbers(2) HAVING assignCentroid(CAST([toUInt8(number)], 'Variant(Array(UInt8), String)'), [[0], [1]]) = 0 SETTINGS analyzer_compatibility_allow_non_aggregate_in_having = 1;
SELECT count() FROM numbers(2) HAVING assignCentroid([toFloat32(number), toFloat32(number)], 'c_prewhere_final_lookup') = 1 SETTINGS analyzer_compatibility_allow_non_aggregate_in_having = 1; -- { serverError NOT_AN_AGGREGATE }
SELECT count() FROM numbers(2) HAVING assignCentroid(CAST([toFloat32(number), toFloat32(number)], 'Dynamic'), 'c_prewhere_final_lookup') = 1 SETTINGS analyzer_compatibility_allow_non_aggregate_in_having = 1; -- { serverError NOT_AN_AGGREGATE }
SELECT count() FROM numbers(2) HAVING joinGet('j_prewhere_final_lookup', 'f', number) = 1 SETTINGS analyzer_compatibility_allow_non_aggregate_in_having = 1; -- { serverError NOT_AN_AGGREGATE }

SELECT '= a comma join cannot use them as a join condition =';
SELECT count() FROM numbers(3) AS a, numbers(3) AS b WHERE joinGet('j_prewhere_final_lookup', 'f', a.number) = joinGet('j_prewhere_final_lookup', 'f', b.number) SETTINGS cross_to_inner_join_rewrite = 1;
SELECT count() FROM numbers(3) AS a, numbers(3) AS b WHERE joinGet('j_prewhere_final_lookup', 'f', a.number) = joinGet('j_prewhere_final_lookup', 'f', b.number) SETTINGS cross_to_inner_join_rewrite = 2; -- { serverError INCORRECT_QUERY }

DROP DICTIONARY c_prewhere_final_lookup;
DROP TABLE centroids_prewhere_final_lookup;
DROP DICTIONARY d_prewhere_final_lookup;
DROP TABLE src_prewhere_final_lookup;
DROP TABLE j_prewhere_final_lookup;
DROP TABLE t_prewhere_final_lookup;
