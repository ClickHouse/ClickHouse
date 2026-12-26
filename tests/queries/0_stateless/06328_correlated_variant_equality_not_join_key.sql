-- A correlated `WHERE` equality of `Variant` values must keep the semantics of `equals`:
-- `Bool true = Int32 1` is 1 with `use_variant_default_implementation_for_comparisons = 1`,
-- while a JOIN key compares the alternative too.

SET allow_experimental_correlated_subqueries = 1;
SET allow_experimental_lateral_join = 1;

DROP TABLE IF EXISTS lhs;
DROP TABLE IF EXISTS rhs;
DROP TABLE IF EXISTS lhs_tuple;
DROP TABLE IF EXISTS rhs_tuple;

CREATE TABLE lhs (id UInt8, k UInt8, x Variant(Bool, Int32)) ENGINE = Memory;
CREATE TABLE rhs (id UInt8, k UInt8, y Variant(Bool, Int32)) ENGINE = Memory;
INSERT INTO lhs SELECT 1, 0, true;
INSERT INTO lhs SELECT 2, 0, toInt32(1);
INSERT INTO lhs SELECT 3, 0, toInt32(2);
INSERT INTO rhs SELECT 1, 0, true;

CREATE TABLE lhs_tuple (id UInt8, x Tuple(Variant(Bool, Int32))) ENGINE = Memory;
CREATE TABLE rhs_tuple (id UInt8, y Tuple(Variant(Bool, Int32))) ENGINE = Memory;
INSERT INTO lhs_tuple SELECT 1, tuple(true::Variant(Bool, Int32));
INSERT INTO lhs_tuple SELECT 2, tuple(toInt32(1)::Variant(Bool, Int32));
INSERT INTO lhs_tuple SELECT 3, tuple(toInt32(2)::Variant(Bool, Int32));
INSERT INTO rhs_tuple SELECT 1, tuple(true::Variant(Bool, Int32));

SELECT 'pairs', l.id, l.x = r.y FROM lhs AS l, rhs AS r ORDER BY l.id;

SELECT 'exists', groupArray(id) FROM (SELECT id FROM lhs AS l WHERE EXISTS (SELECT 1 FROM rhs AS r WHERE r.y = l.x) ORDER BY id);
SELECT 'not exists', groupArray(id) FROM (SELECT id FROM lhs AS l WHERE NOT EXISTS (SELECT 1 FROM rhs AS r WHERE r.y = l.x) ORDER BY id);
SELECT 'scalar', groupArray((id, c)) FROM (SELECT id, (SELECT count() FROM rhs AS r WHERE r.y = l.x) AS c FROM lhs AS l ORDER BY id);
SELECT 'lateral', groupArray((id, c)) FROM (SELECT l.id AS id, s.c AS c FROM lhs AS l INNER JOIN LATERAL (SELECT count() AS c FROM rhs AS r WHERE r.y = l.x) AS s ON true ORDER BY id);
SELECT 'tuple', groupArray(id) FROM (SELECT id FROM lhs_tuple AS l WHERE EXISTS (SELECT 1 FROM rhs_tuple AS r WHERE r.y = l.x) ORDER BY id);
SELECT 'swapped', groupArray(id) FROM (SELECT id FROM lhs AS l WHERE EXISTS (SELECT 1 FROM rhs AS r WHERE l.x = r.y) ORDER BY id);
SELECT 'with another equality', groupArray(id) FROM (SELECT id FROM lhs AS l WHERE EXISTS (SELECT 1 FROM rhs AS r WHERE r.y = l.x AND r.k = l.k) ORDER BY id);
SELECT 'union arms', groupArray(id) FROM (SELECT id FROM lhs AS l WHERE EXISTS (SELECT 1 FROM rhs AS r WHERE r.y = l.x UNION ALL SELECT 1 FROM rhs AS r2 WHERE r2.y = l.x) ORDER BY id);
SELECT 'above union', groupArray(id) FROM (SELECT id FROM lhs AS l WHERE EXISTS (SELECT 1 FROM (SELECT y FROM rhs UNION ALL SELECT y FROM rhs) AS u WHERE u.y = l.x) ORDER BY id);

-- The mode is the one the subquery's `equals` was built with.
SELECT 'outer 0, subquery 1', groupArray(id) FROM (SELECT id FROM lhs AS l WHERE EXISTS (SELECT 1 FROM rhs AS r WHERE r.y = l.x SETTINGS use_variant_default_implementation_for_comparisons = 1) ORDER BY id) SETTINGS use_variant_default_implementation_for_comparisons = 0;
SELECT 'outer 1, subquery 0', groupArray(id) FROM (SELECT id FROM lhs AS l WHERE EXISTS (SELECT 1 FROM rhs AS r WHERE r.y = l.x SETTINGS use_variant_default_implementation_for_comparisons = 0) ORDER BY id) SETTINGS use_variant_default_implementation_for_comparisons = 1;
SELECT 'setting 0', groupArray(id) FROM (SELECT id FROM lhs AS l WHERE EXISTS (SELECT 1 FROM rhs AS r WHERE r.y = l.x) ORDER BY id) SETTINGS use_variant_default_implementation_for_comparisons = 0;

-- The equivalent column is substituted only when `equals` compares `Variant` natively, as a JOIN key does.
SELECT 'substituted, setting 1', countIf(explain ILIKE '%Renaming correlated columns to equivalent expressions%') FROM (EXPLAIN SELECT id FROM lhs AS l WHERE EXISTS (SELECT 1 FROM rhs AS r WHERE r.y = l.x)) SETTINGS correlated_subqueries_substitute_equivalent_expressions = 1, use_variant_default_implementation_for_comparisons = 1;
SELECT 'substituted, setting 0', countIf(explain ILIKE '%Renaming correlated columns to equivalent expressions%') FROM (EXPLAIN SELECT id FROM lhs AS l WHERE EXISTS (SELECT 1 FROM rhs AS r WHERE r.y = l.x)) SETTINGS correlated_subqueries_substitute_equivalent_expressions = 1, use_variant_default_implementation_for_comparisons = 0;

DROP TABLE lhs;
DROP TABLE rhs;
DROP TABLE lhs_tuple;
DROP TABLE rhs_tuple;
