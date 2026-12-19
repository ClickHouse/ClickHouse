-- `-0.` is equal to `0.`, so the operations based on hashing have to treat them as the same key.

SELECT 'IN';
SELECT materialize(-0.) IN (0.), materialize(0.) IN (-0.), -0. IN (0.), materialize(-0.) NOT IN (0.);
SELECT materialize(-0.) IN (SELECT 0.), materialize(0.) IN (SELECT -0.);
SELECT materialize(toFloat32(-0.)) IN (toFloat32(0.)), materialize(toBFloat16(-0.)) IN (toBFloat16(0.));
SELECT materialize(toNullable(-0.)) IN (0.), materialize(toLowCardinality(-0.)) IN (0.);
SELECT materialize((-0., 1)) IN ((0., 1)), materialize([-0.]) IN ([0.]), materialize(map(-0., 1)) IN (map(0., 1));
SELECT materialize(-0.) IN (0., 1.), materialize(1.) IN (-0., 1.);
SELECT x IN (0.) FROM (SELECT arrayJoin([0., -0., 1., nan]) AS x);

SELECT 'GROUP BY';
SELECT count() FROM (SELECT x FROM (SELECT arrayJoin([0., -0.]) AS x) GROUP BY x);
SELECT count() FROM (SELECT x FROM (SELECT toFloat32(arrayJoin([0., -0.])) AS x) GROUP BY x);
SELECT count() FROM (SELECT x FROM (SELECT toNullable(arrayJoin([0., -0.])) AS x) GROUP BY x);
SELECT count() FROM (SELECT x FROM (SELECT toLowCardinality(arrayJoin([0., -0.])) AS x) GROUP BY x);
SELECT count() FROM (SELECT x, y FROM (SELECT arrayJoin([0., -0.]) AS x, 'a' AS y) GROUP BY x, y);
SELECT count() FROM (SELECT x FROM (SELECT [arrayJoin([0., -0.])] AS x) GROUP BY x);
SELECT count() FROM (SELECT x FROM (SELECT (arrayJoin([0., -0.]), 1) AS x) GROUP BY x);
SELECT count() FROM (SELECT x FROM (SELECT number % 2 ? -0. : 0. AS x FROM numbers(100000)) GROUP BY x)
    SETTINGS group_by_two_level_threshold = 1, group_by_two_level_threshold_bytes = 1, max_threads = 4, max_block_size = 1000;
-- NaN keys are grouped by their binary representation, as before.
SELECT count() FROM (SELECT x FROM (SELECT arrayJoin([nan, nan]) AS x) GROUP BY x);

SELECT 'DISTINCT';
SELECT count() FROM (SELECT DISTINCT x FROM (SELECT arrayJoin([0., -0.]) AS x));
SELECT count() FROM (SELECT DISTINCT x, y FROM (SELECT arrayJoin([0., -0.]) AS x, 'a' AS y));
SELECT count() FROM (SELECT DISTINCT x FROM (SELECT toNullable(arrayJoin([0., -0.])) AS x));

SELECT 'LIMIT BY';
SELECT count() FROM (SELECT x FROM (SELECT arrayJoin([0., -0.]) AS x) LIMIT 1 BY x);

SELECT 'JOIN';
SELECT count() FROM (SELECT 0. AS x) AS a JOIN (SELECT -0. AS x) AS b USING (x) SETTINGS join_algorithm = 'hash';
SELECT count() FROM (SELECT -0. AS x) AS a JOIN (SELECT 0. AS x) AS b USING (x) SETTINGS join_algorithm = 'parallel_hash';
SELECT count() FROM (SELECT -0. AS x) AS a JOIN (SELECT 0. AS x) AS b USING (x) SETTINGS join_algorithm = 'grace_hash';
SELECT count() FROM (SELECT -0. AS x) AS a JOIN (SELECT 0. AS x) AS b USING (x) SETTINGS join_algorithm = 'full_sorting_merge';
SELECT count() FROM (SELECT toNullable(-0.) AS x, 1 AS y) AS a JOIN (SELECT 0. AS x, 1 AS y) AS b USING (x, y) SETTINGS join_algorithm = 'hash';

SELECT 'INTERSECT / EXCEPT';
SELECT count() FROM (SELECT 0. INTERSECT ALL SELECT -0.);
SELECT count() FROM (SELECT 0. EXCEPT ALL SELECT -0.);
SELECT count() FROM (SELECT 0. INTERSECT DISTINCT SELECT -0.) SETTINGS rewrite_intersect_except_distinct_to_join = 0;
SELECT count() FROM (SELECT 0. EXCEPT DISTINCT SELECT -0.) SETTINGS rewrite_intersect_except_distinct_to_join = 0;
SELECT count() FROM (SELECT arrayJoin([0., -0., 0.]) INTERSECT ALL SELECT arrayJoin([-0., -0.]));
SELECT count() FROM (SELECT arrayJoin([0., -0., 0.]) EXCEPT ALL SELECT arrayJoin([-0., -0.]));
SELECT count() FROM (SELECT materialize(0.) INTERSECT ALL SELECT if(number = 0, 1., -0.) FROM numbers(2)) SETTINGS max_block_size = 1;
SELECT count() FROM (SELECT toFloat32(0.) INTERSECT ALL SELECT toFloat32(-0.));
SELECT count() FROM (SELECT toBFloat16(0.) INTERSECT ALL SELECT toBFloat16(-0.));
SELECT count() FROM (SELECT toNullable(0.) INTERSECT ALL SELECT toNullable(-0.));
SELECT count() FROM (SELECT 0., 'a' INTERSECT ALL SELECT -0., 'a');
SELECT count() FROM (SELECT (0., 'a') INTERSECT ALL SELECT (-0., 'a'));
SELECT count() FROM (SELECT [0.] INTERSECT ALL SELECT [-0.]);
SELECT count() FROM (SELECT map('a', 0.) INTERSECT ALL SELECT map('a', -0.));
SELECT count() FROM (SELECT 0.::Variant(Float64, String) INTERSECT ALL SELECT (-0.)::Variant(Float64, String));
-- A row keeps its own value.
SELECT groupArray(1 / x) FROM (SELECT materialize(-0.) AS x INTERSECT ALL SELECT 0.);
SELECT groupArray(1 / x) FROM (SELECT arrayJoin([-0., 1.]) AS x EXCEPT ALL SELECT 0.);
DROP TABLE IF EXISTS t_negative_zero_set_l;
DROP TABLE IF EXISTS t_negative_zero_set_r;
CREATE TABLE t_negative_zero_set_l (a UInt8, x Float64) ENGINE = Memory;
CREATE TABLE t_negative_zero_set_r (a UInt8, x Float64) ENGINE = Memory;
INSERT INTO t_negative_zero_set_l VALUES (1, -0.);
INSERT INTO t_negative_zero_set_r VALUES (1, 0.);
-- A filter that tells the zeros apart is not pushed into the branches; a filter on another column still is.
SELECT count() FROM (SELECT a, x FROM (SELECT a, x FROM t_negative_zero_set_l EXCEPT ALL SELECT a, x FROM t_negative_zero_set_r) WHERE 1 / x < 0) SETTINGS query_plan_filter_push_down = 1;
SELECT count() FROM (SELECT a, x FROM (SELECT a, x FROM t_negative_zero_set_l INTERSECT ALL SELECT a, x FROM t_negative_zero_set_r) WHERE 1 / x < 0) SETTINGS query_plan_filter_push_down = 1;
SELECT countIf(explain LIKE 'Filter%') FROM (EXPLAIN SELECT a, x FROM (SELECT a, x FROM t_negative_zero_set_l EXCEPT ALL SELECT a, x FROM t_negative_zero_set_r) WHERE 1 / x < 0 SETTINGS query_plan_filter_push_down = 1);
SELECT countIf(explain LIKE 'Filter%') FROM (EXPLAIN SELECT a, x FROM (SELECT a, x FROM t_negative_zero_set_l EXCEPT ALL SELECT a, x FROM t_negative_zero_set_r) WHERE a = 1 SETTINGS query_plan_filter_push_down = 1);
DROP TABLE t_negative_zero_set_l;
DROP TABLE t_negative_zero_set_r;

-- The query found by SQLancer: the projection and the filter have to agree.
SELECT 'SQLancer';
DROP TABLE IF EXISTS t_negative_zero_keys;
CREATE TABLE t_negative_zero_keys (c0 Int32, c2 Int32) ENGINE = MergeTree ORDER BY c0;
INSERT INTO t_negative_zero_keys VALUES (1, 0), (2, -1537351038), (3, 608612285), (4, -843134361);
SELECT count() FROM t_negative_zero_keys WHERE (atan(false) / c2) NOT IN (log10(1));
SELECT sum((atan(false) / c2) NOT IN (log10(1))) FROM t_negative_zero_keys;
DROP TABLE t_negative_zero_keys;

-- A `Join` engine table keeps a float key with negative zeros replaced in its maps, but reading
-- the table or joining with it must return the stored keys.
SELECT 'Join engine';
DROP TABLE IF EXISTS t_nzk_je_l, t_nzk_je_inner, t_nzk_je_left, t_nzk_je_right, t_nzk_je_full, t_nzk_je_any, t_nzk_je_semi, t_nzk_je_anti,
    t_nzk_je_rsemi, t_nzk_je_f32, t_nzk_je_bf16, t_nzk_je_nullable, t_nzk_je_nulls, t_nzk_je_two, t_nzk_je_nl, t_nzk_je_nfull, t_nzk_je_packed,
    t_nzk_je_mixed;

CREATE TABLE t_nzk_je_l (id UInt8, x Float64) ENGINE = Memory;
INSERT INTO t_nzk_je_l VALUES (1, -0.), (2, 0.), (3, 7.);

CREATE TABLE t_nzk_je_inner (y Float64, id UInt8) ENGINE = Join(ALL, INNER, y);
CREATE TABLE t_nzk_je_left (y Float64, id UInt8) ENGINE = Join(ALL, LEFT, y);
CREATE TABLE t_nzk_je_right (y Float64, id UInt8) ENGINE = Join(ALL, RIGHT, y);
CREATE TABLE t_nzk_je_full (y Float64, id UInt8) ENGINE = Join(ALL, FULL, y);
CREATE TABLE t_nzk_je_any (y Float64, id UInt8) ENGINE = Join(ANY, LEFT, y);
CREATE TABLE t_nzk_je_semi (y Float64, id UInt8) ENGINE = Join(SEMI, LEFT, y);
CREATE TABLE t_nzk_je_anti (y Float64, id UInt8) ENGINE = Join(ANTI, LEFT, y);
CREATE TABLE t_nzk_je_rsemi (y Float64, id UInt8) ENGINE = Join(SEMI, RIGHT, y);
CREATE TABLE t_nzk_je_f32 (y Float32, id UInt8) ENGINE = Join(ALL, INNER, y);
CREATE TABLE t_nzk_je_bf16 (y BFloat16, id UInt8) ENGINE = Join(ALL, INNER, y);
CREATE TABLE t_nzk_je_nullable (y Nullable(Float64), id UInt8) ENGINE = Join(ALL, INNER, y);
CREATE TABLE t_nzk_je_nulls (y Float64, id UInt8) ENGINE = Join(ALL, LEFT, y) SETTINGS join_use_nulls = 1;
CREATE TABLE t_nzk_je_two (y Float64, s String, id UInt8) ENGINE = Join(ALL, INNER, y, s);

INSERT INTO t_nzk_je_inner VALUES (0., 10), (-0., 20);
INSERT INTO t_nzk_je_left VALUES (0., 10), (-0., 20);
INSERT INTO t_nzk_je_right VALUES (0., 10), (-0., 20);
INSERT INTO t_nzk_je_full VALUES (0., 10), (-0., 20);
INSERT INTO t_nzk_je_any VALUES (-0., 20);
INSERT INTO t_nzk_je_semi VALUES (-0., 20);
INSERT INTO t_nzk_je_anti VALUES (-0., 20);
INSERT INTO t_nzk_je_rsemi VALUES (0., 10), (-0., 20);
INSERT INTO t_nzk_je_f32 VALUES (0., 10), (-0., 20);
INSERT INTO t_nzk_je_bf16 VALUES (0., 10), (-0., 20);
INSERT INTO t_nzk_je_nullable VALUES (0., 10), (-0., 20);
INSERT INTO t_nzk_je_nulls VALUES (0., 10), (-0., 20);
INSERT INTO t_nzk_je_two VALUES (0., 'a', 10), (-0., 'a', 20);

SELECT 'read inner', id, toString(y) FROM t_nzk_je_inner ORDER BY id;
SELECT 'read left', id, toString(y) FROM t_nzk_je_left ORDER BY id;
SELECT 'read right', id, toString(y) FROM t_nzk_je_right ORDER BY id;
SELECT 'read full', id, toString(y) FROM t_nzk_je_full ORDER BY id;
SELECT 'read any', id, toString(y) FROM t_nzk_je_any ORDER BY id;
SELECT 'read semi', id, toString(y) FROM t_nzk_je_semi ORDER BY id;
SELECT 'read anti', id, toString(y) FROM t_nzk_je_anti ORDER BY id;
SELECT 'read right semi', id, toString(y) FROM t_nzk_je_rsemi ORDER BY id;
SELECT 'read Float32', id, toString(y) FROM t_nzk_je_f32 ORDER BY id;
SELECT 'read BFloat16', id, toString(y) FROM t_nzk_je_bf16 ORDER BY id;
SELECT 'read Nullable', id, toString(y) FROM t_nzk_je_nullable ORDER BY id;
SELECT 'read join_use_nulls', id, toString(y) FROM t_nzk_je_nulls ORDER BY id;

-- A mutation rewrites the table from what it reads.
ALTER TABLE t_nzk_je_inner DELETE WHERE id = 99;
SELECT 'read mutated', id, toString(y) FROM t_nzk_je_inner ORDER BY id;

SELECT 'inner', l.id, toString(l.x), r.id, toString(r.y) FROM t_nzk_je_l AS l ALL INNER JOIN t_nzk_je_inner AS r ON l.x = r.y ORDER BY l.id, r.id;
SELECT 'left', l.id, toString(l.x), r.id, toString(r.y) FROM t_nzk_je_l AS l ALL LEFT JOIN t_nzk_je_left AS r ON l.x = r.y ORDER BY l.id, r.id;
SELECT 'right', l.id, toString(l.x), r.id, toString(r.y) FROM t_nzk_je_l AS l ALL RIGHT JOIN t_nzk_je_right AS r ON l.x = r.y ORDER BY l.id, r.id;
SELECT 'full', l.id, toString(l.x), r.id, toString(r.y) FROM t_nzk_je_l AS l ALL FULL JOIN t_nzk_je_full AS r ON l.x = r.y ORDER BY l.id, r.id;
SELECT 'any left', l.id, toString(l.x), r.id, toString(r.y) FROM t_nzk_je_l AS l ANY LEFT JOIN t_nzk_je_any AS r ON l.x = r.y ORDER BY l.id, r.id;
SELECT 'left semi', l.id, toString(l.x), r.id, toString(r.y) FROM t_nzk_je_l AS l LEFT SEMI JOIN t_nzk_je_semi AS r ON l.x = r.y ORDER BY l.id, r.id;
SELECT 'left anti', l.id, toString(l.x), r.id, toString(r.y) FROM t_nzk_je_l AS l LEFT ANTI JOIN t_nzk_je_anti AS r ON l.x = r.y ORDER BY l.id, r.id;
SELECT 'right semi', l.id, toString(l.x), r.id, toString(r.y) FROM t_nzk_je_l AS l RIGHT SEMI JOIN t_nzk_je_rsemi AS r ON l.x = r.y ORDER BY l.id, r.id;
SELECT 'join_use_nulls', l.id, toString(l.x), r.id, toString(r.y) FROM t_nzk_je_l AS l ALL LEFT JOIN t_nzk_je_nulls AS r ON l.x = r.y ORDER BY l.id, r.id SETTINGS join_use_nulls = 1;
SELECT 'two keys', l.id, toString(l.x), r.id, toString(r.y) FROM (SELECT id, x, 'a' AS s FROM t_nzk_je_l) AS l ALL INNER JOIN t_nzk_je_two AS r ON l.x = r.y AND l.s = r.s ORDER BY l.id, r.id;
SELECT 'using right', l.id, toString(y), r.id FROM (SELECT id, x AS y FROM t_nzk_je_l) AS l ALL RIGHT JOIN t_nzk_je_right AS r USING (y) ORDER BY l.id, r.id;
SELECT 'using inner', l.id, toString(y), r.id FROM (SELECT id, x AS y FROM t_nzk_je_l) AS l ALL INNER JOIN t_nzk_je_inner AS r USING (y) ORDER BY l.id, r.id;

-- A FULL JOIN USING with a Nullable left key promotes the merged key to Nullable.
CREATE TABLE t_nzk_je_nl (y Nullable(Float64), str String) ENGINE = Memory;
CREATE TABLE t_nzk_je_nfull (y Float64, s String) ENGINE = Join(ALL, FULL, y);
INSERT INTO t_nzk_je_nl VALUES (1., 'a'), (2., 'b'), (NULL, 'null_row');
INSERT INTO t_nzk_je_nfull VALUES (1., 'x'), (3., 'z');
SELECT 'promoted using', toString(y), isNull(y), str FROM t_nzk_je_nl FULL JOIN t_nzk_je_nfull USING (y) ORDER BY str, y SETTINGS join_use_nulls = 0;
INSERT INTO t_nzk_je_nl VALUES (-0., 'nz'), (0., 'pz');
INSERT INTO t_nzk_je_nfull VALUES (0., 'r0');
SELECT 'promoted on', toString(l.y), toString(r.y), str, s FROM t_nzk_je_nl AS l FULL JOIN t_nzk_je_nfull AS r ON l.y = r.y ORDER BY str, s SETTINGS join_use_nulls = 0;

CREATE TABLE t_nzk_je_packed (y Float64, z UInt32, id UInt8) ENGINE = Join(ALL, LEFT, y, z);
INSERT INTO t_nzk_je_packed VALUES (-0., 1, 10), (0., 1, 20), (7., 2, 30), (-0., 3, 40), (-1.5, 4, 50);
SELECT 'read packed', id, toString(y), z FROM t_nzk_je_packed ORDER BY id;
SELECT 'read packed keys only', toString(y), z FROM t_nzk_je_packed ORDER BY toString(y), z;
SELECT 'read packed by row', id, toString(y), z FROM t_nzk_je_packed ORDER BY id SETTINGS max_block_size = 1;
SELECT 'read left by row', id, toString(y) FROM t_nzk_je_left ORDER BY id SETTINGS max_block_size = 1;

CREATE TABLE t_nzk_je_mixed (y Float64, z UInt32) ENGINE = Join(ALL, LEFT, y, z);
INSERT INTO t_nzk_je_mixed SELECT if(number % 3 = 0, -0., number), number FROM numbers(100);
SELECT 'read mixed', countIf(toString(y) = '-0' AND z % 3 = 0), countIf(toString(y) = toString(z)), count() FROM t_nzk_je_mixed;
SELECT 'read mixed by 7', countIf(toString(y) = '-0' AND z % 3 = 0), countIf(toString(y) = toString(z)), count() FROM t_nzk_je_mixed SETTINGS max_block_size = 7;

DROP TABLE t_nzk_je_l, t_nzk_je_inner, t_nzk_je_left, t_nzk_je_right, t_nzk_je_full, t_nzk_je_any, t_nzk_je_semi, t_nzk_je_anti,
    t_nzk_je_rsemi, t_nzk_je_f32, t_nzk_je_bf16, t_nzk_je_nullable, t_nzk_je_nulls, t_nzk_je_two, t_nzk_je_nl, t_nzk_je_nfull, t_nzk_je_packed,
    t_nzk_je_mixed;
