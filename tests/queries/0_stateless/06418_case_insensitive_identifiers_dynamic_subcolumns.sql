-- With `enable_case_insensitive_syntax` a `JSON` path and a `Map` key are read as the query spells them, whatever type wraps them.

-- A replica resolves the query text ignoring case too, so names that differ only in case collide there.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_dyn;
DROP TABLE IF EXISTS t_dyn_collision;

CREATE TABLE t_dyn
(
    Id UInt8,
    N Nullable(JSON),
    Arr Array(Nullable(JSON)),
    Tup Tuple(J Nullable(JSON), K UInt8),
    NTup Nullable(Tuple(J JSON)),
    V Variant(JSON, String),
    Typed Nullable(JSON(Abc UInt32)),
    M Map(String, UInt8),
    ArrM Array(Map(String, UInt8))
)
ENGINE = MergeTree ORDER BY Id;

INSERT INTO t_dyn VALUES (1, '{"Abc" : 1, "abc" : 2}', ['{"Abc" : 1, "abc" : 2}'], ('{"Abc" : 1, "abc" : 2}', 5), tuple('{"Abc" : 1, "abc" : 2}'), '{"Abc" : 1, "abc" : 2}'::JSON, '{"Abc" : 1}', {'Abc' : 1, 'abc' : 2}, [{'Abc' : 1, 'abc' : 2}]);
INSERT INTO t_dyn VALUES (2, '{"Abc" : 1}', ['{"Abc" : 1}'], ('{"Abc" : 1}', 5), tuple('{"Abc" : 1}'), '{"Abc" : 1}'::JSON, '{"Abc" : 1}', {'Abc' : 1}, [{'Abc' : 1}]);

CREATE TABLE t_dyn_collision
(
    A Tuple(X JSON, x JSON),
    B Tuple(X Nullable(JSON), x Nullable(JSON)),
    C Tuple(X JSON, x UInt8),
    D Tuple(M Map(String, UInt8), m Map(String, UInt8)),
    E Tuple(X Tuple(a UInt8), x UInt8, j JSON)
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_dyn_collision VALUES (('{"Abc" : 1}', '{"Abc" : 2}'), ('{"Abc" : 1}', '{"Abc" : 2}'), ('{"Abc" : 1}', 3), ({'Abc' : 1}, {'Abc' : 2}), (tuple(1), 2, '{"Abc" : 1}'));

SET enable_case_insensitive_syntax = 1;

SELECT '-- a path under Nullable, Array, Tuple and Variant';
SELECT n.Abc, N.abc, n.Abc.:Int64 FROM t_dyn ORDER BY id FORMAT TSVWithNames;
SELECT arr.Abc, tup.j.Abc, ntup.j.Abc, v.json.Abc FROM t_dyn ORDER BY id FORMAT TSVWithNames;
SELECT typed.Abc, typed.abc FROM t_dyn ORDER BY id;
SELECT id FROM t_dyn WHERE n.Abc = 1 ORDER BY id;

SELECT '-- a key of a Map';
SELECT m.key_Abc, M.key_abc, arrm.key_Abc FROM t_dyn ORDER BY id FORMAT TSVWithNames;

SELECT '-- static subcolumns next to them are matched ignoring case';
SELECT tup.k, m.KEYS, arrm.SIZE0 FROM t_dyn ORDER BY id;

SELECT '-- in an expression';
SELECT s.Abc, s.abc FROM (SELECT n AS s, id FROM t_dyn) ORDER BY id;
SELECT s.j.Abc FROM (SELECT tup AS s, id FROM t_dyn) ORDER BY id;
SELECT n AS s, S.Abc, m AS mm, MM.key_Abc FROM t_dyn ORDER BY id;
SELECT arrayMap(X -> X.Abc, arr), arrayMap(X -> X.key_Abc, arrm) FROM t_dyn ORDER BY id;
SELECT e.Abc FROM t_dyn ARRAY JOIN arr AS E ORDER BY id;

SELECT '-- through a shard';
SELECT n.Abc, tup.j.Abc, m.key_Abc FROM remote('127.0.0.2', currentDatabase(), 't_dyn') ORDER BY id;

SELECT '-- static members that differ only in case collide before a path too';
SELECT a.X.Abc FROM t_dyn_collision; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT a.x.Abc FROM t_dyn_collision; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT b.X.Abc FROM t_dyn_collision; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT c.X.Abc FROM t_dyn_collision; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT d.M.key_Abc FROM t_dyn_collision; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT s.X.Abc FROM (SELECT a AS s FROM t_dyn_collision); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT s.X.Abc FROM (SELECT b AS s FROM t_dyn_collision); -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT a AS s, s.X.Abc FROM t_dyn_collision; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT arrayMap(z -> z.X.Abc, [a]) FROM t_dyn_collision; -- { serverError AMBIGUOUS_IDENTIFIER }
SELECT '-- a member with no path is not affected';
SELECT e.X.a, e.J.Abc FROM t_dyn_collision;

DROP TABLE t_dyn;
DROP TABLE t_dyn_collision;
