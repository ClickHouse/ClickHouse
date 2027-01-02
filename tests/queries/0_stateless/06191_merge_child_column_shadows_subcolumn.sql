-- A `Merge` table reads a subcolumn of its column (`t.a` of `t Tuple(a UInt8)`). A child that declares, next to `t`,
-- a column of its own named `t.a` must still give the subcolumn, not that column.

DROP TABLE IF EXISTS c1;
DROP TABLE IF EXISTS c2;
DROP TABLE IF EXISTS mt;

CREATE TABLE c1 (id UInt32, t Tuple(a UInt8)) ENGINE = Memory;
CREATE TABLE c2 (id UInt32, t Tuple(a UInt8), `t.a` UInt8) ENGINE = Memory;
INSERT INTO c1 VALUES (1, tuple(1));
INSERT INTO c2 VALUES (2, tuple(2), 99);
CREATE TABLE mt (id UInt32, t Tuple(a UInt8)) ENGINE = Merge(currentDatabase(), '^c[12]$');

SELECT '-- tuple';
SELECT id, t, t.a FROM mt ORDER BY id;
SELECT id, tupleElement(t, 'a') FROM mt ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, tupleElement(t, 'a') FROM mt ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT t.a FROM mt ORDER BY t.a;
SELECT id FROM mt WHERE t.a = 2;
-- The child's own column is unchanged when read directly.
SELECT id, t.a, `t.a` FROM c2;

DROP TABLE IF EXISTS a1;
DROP TABLE IF EXISTS a2;
DROP TABLE IF EXISTS am;

CREATE TABLE a1 (id UInt32, n Nullable(UInt8), s String, j JSON) ENGINE = MergeTree ORDER BY id;
CREATE TABLE a2 (id UInt32, n Nullable(UInt8), s String, j JSON, `n.null` UInt8, `s.size` UInt64, `j.a` String) ENGINE = MergeTree ORDER BY id;
INSERT INTO a1 VALUES (1, 5, 'abc', '{"a":"x1"}');
INSERT INTO a2 VALUES (2, 5, 'abc', '{"a":"x2"}', 1, 100, 'SHADOW');
CREATE TABLE am (id UInt32, n Nullable(UInt8), s String, j JSON) ENGINE = Merge(currentDatabase(), '^a[12]$');

SELECT '-- merge tree';
SELECT id, isNull(n), length(s), j.a FROM am ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, isNull(n), length(s), j.a FROM am ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT count(n) FROM am SETTINGS optimize_functions_to_subcolumns = 0;
SELECT count(n) FROM am SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, n.null, s.size, j.a, j FROM am ORDER BY id;
SELECT id FROM am WHERE j.a = 'x2' SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT id FROM am WHERE j.a = 'x2' SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;
SELECT count() FROM am WHERE isNull(n) SETTINGS optimize_functions_to_subcolumns = 1, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT count() FROM am WHERE isNull(n) SETTINGS optimize_functions_to_subcolumns = 1, optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;
-- A PREWHERE moved into the child would be evaluated over the child's own column.
SELECT id FROM am PREWHERE j.a = 'x2'; -- { serverError ILLEGAL_PREWHERE }

DROP TABLE IF EXISTS r1;
DROP TABLE IF EXISTS r2;
DROP TABLE IF EXISTS rm;

-- The child's `t.a` is declared before `t`, so it also owns the subcolumn name `t.a.b`.
CREATE TABLE r1 (id UInt32, t Tuple(a Tuple(b UInt8))) ENGINE = Memory;
CREATE TABLE r2 (id UInt32, `t.a` Tuple(b UInt8), t Tuple(a Tuple(b UInt8))) ENGINE = Memory;
INSERT INTO r1 VALUES (1, tuple(tuple(1)));
INSERT INTO r2 VALUES (2, tuple(99), tuple(tuple(2)));
CREATE TABLE rm (id UInt32, t Tuple(a Tuple(b UInt8))) ENGINE = Merge(currentDatabase(), '^r[12]$');

SELECT '-- nested';
SELECT id, t.a.b, t.a FROM rm ORDER BY id;

DROP TABLE IF EXISTS o1;
DROP TABLE IF EXISTS om;

-- Here the `Merge` table's `t.a` is declared before `t` and owns `t.a.b`, while the child's `t` does.
CREATE TABLE o1 (id UInt32, t Tuple(a Tuple(b UInt8)), `t.a` Tuple(b UInt8)) ENGINE = Memory;
INSERT INTO o1 VALUES (1, tuple(tuple(99)), tuple(2));
CREATE TABLE om (id UInt32, `t.a` Tuple(b UInt8), t Tuple(a Tuple(b UInt8))) ENGINE = Merge(currentDatabase(), '^o1$');

SELECT '-- merge column order';
SELECT t.a.b FROM om;
SELECT t, t.a.b FROM om;
SELECT t.a.b, t.a, t FROM om;
SELECT t.a.b FROM om PREWHERE t.a.b = 2; -- { serverError ILLEGAL_PREWHERE }

DROP TABLE IF EXISTS jc;
DROP TABLE IF EXISTS jm;

-- The child reads the path `j.a.b` of the `Merge` column `j.a` from its own `JSON` column `j`.
CREATE TABLE jc (id UInt32, j JSON, `j.a` JSON, `j.x` UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO jc VALUES (1, '{"a":{"b":99}}', '{"b":2}', 7);
CREATE TABLE jm (id UInt32, `j.a` JSON, `j.x` UInt8) ENGINE = Merge(currentDatabase(), '^jc$');

SELECT '-- json path';
SELECT id, j.a.b FROM jm;
SELECT id FROM jm WHERE j.a.b = 2 SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT id FROM jm PREWHERE j.a.b = 2; -- { serverError ILLEGAL_PREWHERE }
-- `j.x` has no subcolumns, so the child reads it as is.
SELECT id, j.x FROM jm PREWHERE j.x = 7;

DROP TABLE IF EXISTS q1;
DROP TABLE IF EXISTS q2;
DROP TABLE IF EXISTS qm;

CREATE TABLE q1 (id UInt32, q QBit(Float32, 8)) ENGINE = Memory;
CREATE TABLE q2 (id UInt32, q QBit(Float32, 8), `q.1` FixedString(1)) ENGINE = Memory;
INSERT INTO q1 VALUES (1, [1, 2, 3, 4, 5, 6, 7, 8]);
INSERT INTO q2 VALUES (2, [1, 2, 3, 4, 5, 6, 7, 8], 'Z');
CREATE TABLE qm (id UInt32, q QBit(Float32, 8)) ENGINE = Merge(currentDatabase(), '^q[12]$');

SELECT '-- qbit';
SELECT id, hex(q.1) FROM qm ORDER BY id;
SELECT id, round(L2DistanceTransposed(q, CAST([1, 2, 3, 4, 5, 6, 7, 9] AS Array(Float32)), 32), 4) FROM qm ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 0;
SELECT id, round(L2DistanceTransposed(q, CAST([1, 2, 3, 4, 5, 6, 7, 9] AS Array(Float32)), 32), 4) FROM qm ORDER BY id SETTINGS optimize_qbit_distance_function_reads = 1;

DROP TABLE IF EXISTS g1;
DROP TABLE IF EXISTS g2;
DROP TABLE IF EXISTS gm;

-- A child with `t.a` but without `t` keeps giving its own column.
CREATE TABLE g1 (id UInt32, t Tuple(a UInt8)) ENGINE = Memory;
CREATE TABLE g2 (id UInt32, `t.a` UInt8) ENGINE = Memory;
INSERT INTO g1 VALUES (1, tuple(1));
INSERT INTO g2 VALUES (2, 99);
CREATE TABLE gm (id UInt32, t Tuple(a UInt8)) ENGINE = Merge(currentDatabase(), '^g[12]$');

SELECT '-- child without the column';
SELECT id, t, t.a FROM gm ORDER BY id;

DROP TABLE IF EXISTS f1;
DROP TABLE IF EXISTS fm;

CREATE TABLE f1 (id UInt32, `n.a` Array(UInt8)) ENGINE = Memory;
INSERT INTO f1 VALUES (1, [7, 8]);
SET flatten_nested = 0;
CREATE TABLE fm (id UInt32, n Nested(a UInt8)) ENGINE = Merge(currentDatabase(), '^f1$');

SELECT '-- flattened nested child';
SELECT id, n.a FROM fm;

DROP TABLE IF EXISTS x1;
DROP TABLE IF EXISTS x2;
DROP TABLE IF EXISTS xm;

-- A row policy and an `ALIAS` column of the child read the child's own `t.a`.
CREATE TABLE x1 (id UInt32, t Tuple(a UInt8)) ENGINE = Memory;
CREATE TABLE x2 (id UInt32, t Tuple(a UInt8), `t.a` UInt8, x UInt8 ALIAS `t.a`) ENGINE = Memory;
INSERT INTO x1 VALUES (1, tuple(1));
INSERT INTO x2 (id, t, `t.a`) VALUES (2, tuple(2), 99);
CREATE TABLE xm (id UInt32, t Tuple(a UInt8), x UInt8) ENGINE = Merge(currentDatabase(), '^x[12]$');

SELECT '-- alias and row policy';
SELECT id, x, t.a FROM xm ORDER BY id;
CREATE ROW POLICY p_06191 ON x2 USING `t.a` = 99 AS PERMISSIVE TO ALL;
SELECT id FROM xm ORDER BY id;
SELECT id, t.a FROM xm ORDER BY id;
SELECT id, x, t.a FROM xm ORDER BY id;
DROP ROW POLICY p_06191 ON x2;

DROP TABLE IF EXISTS d1;
DROP TABLE IF EXISTS d2;
DROP TABLE IF EXISTS dm;

-- `Distributed` children run the query themselves.
CREATE TABLE d1 AS c1 ENGINE = Distributed(test_shard_localhost, currentDatabase(), c1);
CREATE TABLE d2 AS c2 ENGINE = Distributed(test_shard_localhost, currentDatabase(), c2);
CREATE TABLE dm (id UInt32, t Tuple(a UInt8)) ENGINE = Merge(currentDatabase(), '^d[12]$');

SELECT '-- distributed';
SELECT id, t.a FROM dm ORDER BY id SETTINGS prefer_localhost_replica = 0;
SELECT id, t.a FROM dm ORDER BY id SETTINGS prefer_localhost_replica = 1;
SELECT sum(t.a) FROM dm SETTINGS prefer_localhost_replica = 0;
SELECT sum(t.a) FROM dm SETTINGS prefer_localhost_replica = 1;
-- A JOIN reads the `Distributed` child at `FetchColumns`.
SELECT d.id, d.t, d.t.a FROM dm AS d INNER JOIN (SELECT toUInt32(number) AS id FROM numbers(3)) AS r ON d.id = r.id ORDER BY d.id; -- { serverError NOT_IMPLEMENTED }

DROP TABLE IF EXISTS e1;
DROP TABLE IF EXISTS de;
DROP TABLE IF EXISTS em;

-- The `Distributed` child's `t` is an `ALIAS`.
CREATE TABLE e1 (id UInt32, `t.a` UInt8) ENGINE = Memory;
INSERT INTO e1 VALUES (2, 99);
CREATE TABLE de (id UInt32, t Tuple(a UInt8) ALIAS tuple(toUInt8(id)), `t.a` UInt8) ENGINE = Distributed(test_shard_localhost, currentDatabase(), e1);
CREATE TABLE em (id UInt32, t Tuple(a UInt8)) ENGINE = Merge(currentDatabase(), '^de$');

SELECT '-- distributed alias';
SELECT id, t, t.a FROM em SETTINGS prefer_localhost_replica = 0;
SELECT id, t.a FROM em WHERE t.a = 2 SETTINGS prefer_localhost_replica = 0;
SELECT id FROM em WHERE t.a = 99 SETTINGS prefer_localhost_replica = 0;

DROP TABLE IF EXISTS y2;
DROP TABLE IF EXISTS ym;
DROP TABLE IF EXISTS yd;
DROP TABLE IF EXISTS ydm;

-- The child's `t` is an `ALIAS` over its own column `t.a`.
CREATE TABLE y2 (id UInt32, `t.a` UInt8, t Tuple(a UInt8) ALIAS tuple(`t.a`)) ENGINE = Memory;
INSERT INTO y2 VALUES (2, 7);
CREATE TABLE ym (id UInt32, t Tuple(a UInt8)) ENGINE = Merge(currentDatabase(), '^y2$');
CREATE TABLE yd (id UInt32, `t.a` UInt8, t Tuple(a UInt8) ALIAS tuple(`t.a`)) ENGINE = Distributed(test_shard_localhost, currentDatabase(), y2);
CREATE TABLE ydm (id UInt32, t Tuple(a UInt8)) ENGINE = Merge(currentDatabase(), '^yd$');

SELECT '-- alias over the shadowing column';
SELECT id, t, t.a FROM ym;
SELECT id FROM ym WHERE t.a = 7;
SELECT id, t, t.a FROM ydm SETTINGS prefer_localhost_replica = 0;
SELECT id FROM ydm WHERE t.a = 7 SETTINGS prefer_localhost_replica = 0;

DROP TABLE IF EXISTS z1;
DROP TABLE IF EXISTS zd;
DROP TABLE IF EXISTS zm;

-- An `ALIAS` of a `Distributed` child reads the child's own `t.a`.
CREATE TABLE z1 (id UInt32, t Tuple(a UInt8), `t.a` UInt8) ENGINE = Memory;
INSERT INTO z1 VALUES (2, tuple(2), 99);
CREATE TABLE zd (id UInt32, t Tuple(a UInt8), `t.a` UInt8, x UInt16 ALIAS `t.a` + 1) ENGINE = Distributed(test_shard_localhost, currentDatabase(), z1);
CREATE TABLE zm (id UInt32, t Tuple(a UInt8), x UInt16) ENGINE = Merge(currentDatabase(), '^zd$');

SELECT '-- distributed alias of the shadowing column';
SELECT id, x, t.a FROM zm SETTINGS prefer_localhost_replica = 0;
SELECT id, x, t.a FROM zm SETTINGS prefer_localhost_replica = 1;
SELECT id, x FROM zm WHERE t.a = 2 SETTINGS prefer_localhost_replica = 0;
SELECT id FROM zm WHERE x = 100 SETTINGS prefer_localhost_replica = 0;

DROP TABLE IF EXISTS w2;
DROP TABLE IF EXISTS wm;
DROP TABLE IF EXISTS v2;
DROP TABLE IF EXISTS vm;

-- An `EPHEMERAL` `t` cannot be read, so the child's own `t.a` is read, as for a child without `t`.
CREATE TABLE w2 (id UInt32, t Tuple(a UInt8) EPHEMERAL tuple(7), `t.a` UInt8) ENGINE = Memory;
INSERT INTO w2 (id, `t.a`) VALUES (2, 5);
CREATE TABLE wm (id UInt32, t Tuple(a UInt8)) ENGINE = Merge(currentDatabase(), '^w2$');
-- An `EPHEMERAL` `t.a` stores nothing; the subcolumn of `t` is read.
CREATE TABLE v2 (id UInt32, t Tuple(a UInt8), `t.a` UInt8 EPHEMERAL 5) ENGINE = Memory;
INSERT INTO v2 (id, t) VALUES (3, tuple(3));
CREATE TABLE vm (id UInt32, t Tuple(a UInt8)) ENGINE = Merge(currentDatabase(), '^v2$');

SELECT '-- ephemeral';
SELECT id, t.a FROM wm;
SELECT id FROM wm WHERE t.a = 5;
SELECT id, t, t.a FROM vm;

DROP TABLE IF EXISTS u2;
DROP TABLE IF EXISTS um;

-- An `ALIAS` column of a child with an `EPHEMERAL` `t` reads the child's own `t.a`, which the `Merge` table gets too.
CREATE TABLE u2 (id UInt32, t Tuple(a UInt8) EPHEMERAL tuple(7), `t.a` UInt8, x UInt8 ALIAS `t.a` + 1) ENGINE = Memory;
INSERT INTO u2 (id, `t.a`) VALUES (4, 5);
CREATE TABLE um (id UInt32, t Tuple(a UInt8), x UInt8) ENGINE = Merge(currentDatabase(), '^u2$');
SELECT id, x, t.a FROM um;

DROP TABLE um;
DROP TABLE u2;
DROP TABLE vm;
DROP TABLE v2;
DROP TABLE wm;
DROP TABLE w2;
DROP TABLE zm;
DROP TABLE zd;
DROP TABLE z1;
DROP TABLE ydm;
DROP TABLE yd;
DROP TABLE ym;
DROP TABLE y2;
DROP TABLE em;
DROP TABLE de;
DROP TABLE e1;
DROP TABLE dm;
DROP TABLE d2;
DROP TABLE d1;
DROP TABLE xm;
DROP TABLE x2;
DROP TABLE x1;
DROP TABLE fm;
DROP TABLE f1;
DROP TABLE gm;
DROP TABLE g2;
DROP TABLE g1;
DROP TABLE qm;
DROP TABLE q2;
DROP TABLE q1;
DROP TABLE jm;
DROP TABLE jc;
DROP TABLE om;
DROP TABLE o1;
DROP TABLE rm;
DROP TABLE r2;
DROP TABLE r1;
DROP TABLE am;
DROP TABLE a2;
DROP TABLE a1;
DROP TABLE mt;
DROP TABLE c2;
DROP TABLE c1;
