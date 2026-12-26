-- Reading a subcolumn (`s.size`, `n.null`, `a.size0`, a `JSON` path `j.a`, `t.a`) through a `Buffer` table or a materialized
-- view whose target table declares, next to the parent column, a column named like that subcolumn.

-- `StorageBuffer` warns about every column whose type differs from the destination - do not send these warnings to the client.
SET send_logs_level = 'fatal';

CREATE TABLE dst (id UInt32, s String, n Nullable(UInt8), a Array(UInt8), j JSON, `s.size` UInt64, `n.null` UInt8, `a.size0` UInt64, `j.a` String)
    ENGINE = MergeTree ORDER BY (`n.null`, id);
INSERT INTO dst VALUES (1, 'a', NULL, [], '{"a":"x1"}', 70, 0, 70, 'S1'), (2, 'abc', 5, [1, 2], '{"a":"x2"}', 100, 1, 100, 'SHADOW');

CREATE TABLE buf (id UInt32, s String, n Nullable(UInt8), a Array(UInt8), j JSON)
    ENGINE = Buffer(currentDatabase(), dst, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE src (id UInt32, s String, n Nullable(UInt8), a Array(UInt8), j JSON) ENGINE = Null;
CREATE MATERIALIZED VIEW mv TO dst (id UInt32, s String, n Nullable(UInt8), a Array(UInt8), j JSON) AS SELECT * FROM src;

SELECT 'Buffer';
SELECT id, s.size, length(s), n.null, isNull(n), a.size0, length(a), empty(a), j.a FROM buf ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, s.size, length(s), n.null, isNull(n), a.size0, length(a), empty(a), j.a FROM buf ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT count(n), countIf(isNull(n)), sumIf(id, isNotNull(n)) FROM buf;
SELECT 'materialized view';
SELECT id, s.size, length(s), n.null, isNull(n), a.size0, length(a), empty(a), j.a FROM mv ORDER BY id SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, s.size, length(s), n.null, isNull(n), a.size0, length(a), empty(a), j.a FROM mv ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT count(n), countIf(isNull(n)), sumIf(id, isNotNull(n)) FROM mv;
SELECT 'refreshable materialized view';
CREATE MATERIALIZED VIEW rmv REFRESH EVERY 1 YEAR APPEND TO dst (id UInt32, s String, n Nullable(UInt8), a Array(UInt8), j JSON)
    EMPTY AS SELECT * FROM src;
SELECT id, s.size, length(s), n.null, isNull(n), a.size0, length(a), empty(a), j.a FROM rmv ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id FROM rmv WHERE n.null = 0;
SELECT id FROM rmv PREWHERE n.null = 0;

SELECT 'Filters';
SELECT id FROM buf WHERE n.null = 0 SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT id FROM buf WHERE n.null = 0 SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;
SELECT id FROM buf WHERE n.null = 0 SETTINGS query_plan_filter_push_down = 0;
SELECT id FROM buf WHERE NOT isNull(n) SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT id FROM buf WHERE NOT isNull(n) SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;
SELECT id FROM buf WHERE length(s) = 3 SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT id FROM buf WHERE length(s) = 3 SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;
SELECT id FROM buf WHERE j.a = 'x2' SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT id FROM buf WHERE j.a = 'x2' SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;
SELECT id FROM buf WHERE isNull(n) SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT id FROM buf WHERE isNull(n) SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;
SELECT id FROM mv WHERE n.null = 0 SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT id FROM mv WHERE n.null = 0 SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;
SELECT id FROM mv WHERE n.null = 0 SETTINGS query_plan_filter_push_down = 0;
SELECT id FROM mv WHERE NOT isNull(n) SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT id FROM mv WHERE length(s) = 3 SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT id FROM mv WHERE j.a = 'x2' SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT id FROM mv WHERE j.a = 'x2' SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;
SELECT id FROM mv WHERE isNull(n) SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT 'PREWHERE';
SELECT id FROM buf PREWHERE n.null = 0;
SELECT id FROM buf PREWHERE j.a = 'x2';
SELECT id FROM mv PREWHERE n.null = 0;

SELECT 'Read in order';
SELECT id FROM buf ORDER BY n.null, id SETTINGS optimize_read_in_order = 1;
SELECT id FROM mv ORDER BY n.null, id SETTINGS optimize_read_in_order = 1;

SELECT 'Differing type of a column';
CREATE TABLE buf2 (id UInt64, s String, n Nullable(UInt8))
    ENGINE = Buffer(currentDatabase(), dst, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
SELECT id, s.size, length(s), n.null, isNull(n) FROM buf2 ORDER BY id SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id FROM buf2 WHERE n.null = 1;

SELECT 'Distributed';
CREATE TABLE dd AS dst ENGINE = Distributed(test_shard_localhost, currentDatabase(), dst);
CREATE TABLE bufd (id UInt32, s String, n Nullable(UInt8), a Array(UInt8), j JSON)
    ENGINE = Buffer(currentDatabase(), dd, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
SELECT id, s.size, length(s), n.null, isNull(n), a.size0, j.a FROM bufd ORDER BY id SETTINGS prefer_localhost_replica = 0;
SELECT id, s.size, length(s), n.null, isNull(n), a.size0, j.a FROM bufd ORDER BY id SETTINGS prefer_localhost_replica = 1;
SELECT id FROM bufd WHERE n.null = 0 SETTINGS prefer_localhost_replica = 0;

SELECT 'Chains';
CREATE TABLE bufmv (id UInt32, s String, n Nullable(UInt8), a Array(UInt8), j JSON)
    ENGINE = Buffer(currentDatabase(), mv, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
SELECT id, s.size, length(s), n.null, isNull(n), a.size0, j.a FROM bufmv ORDER BY id;
CREATE TABLE m (id UInt32, s String, n Nullable(UInt8), a Array(UInt8), j JSON) ENGINE = Merge(currentDatabase(), '^buf$');
SELECT id, s.size, length(s), n.null, isNull(n), a.size0, j.a FROM m ORDER BY id;

SELECT 'Rows in the Buffer and in the destination';
INSERT INTO buf VALUES (3, 'xy', NULL, [7], '{"a":"x3"}');
SELECT id, s.size, length(s), n.null, isNull(n), a.size0, length(a), empty(a), j.a FROM buf ORDER BY id;
SELECT id FROM buf WHERE n.null = 1 ORDER BY id;

SELECT 'Row policy';
CREATE ROW POLICY p_06192 ON buf USING n.null = 1 TO ALL;
SELECT id FROM buf ORDER BY id;
DROP ROW POLICY p_06192 ON buf;

SELECT 'Memory: Tuple';
CREATE TABLE dst_t (id UInt32, t Tuple(a UInt8), `t.a` UInt8) ENGINE = Memory;
INSERT INTO dst_t VALUES (2, tuple(2), 99);
CREATE TABLE buf_t (id UInt32, t Tuple(a UInt8))
    ENGINE = Buffer(currentDatabase(), dst_t, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE src_t (id UInt32, t Tuple(a UInt8)) ENGINE = Null;
CREATE MATERIALIZED VIEW mv_t TO dst_t (id UInt32, t Tuple(a UInt8)) AS SELECT * FROM src_t;
SELECT id, t.a, tupleElement(t, 'a') FROM buf_t SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, t.a, tupleElement(t, 'a') FROM buf_t SETTINGS optimize_functions_to_subcolumns = 1;
SELECT id, t.a, tupleElement(t, 'a') FROM mv_t SETTINGS optimize_functions_to_subcolumns = 0;
SELECT id, t.a, tupleElement(t, 'a') FROM mv_t SETTINGS optimize_functions_to_subcolumns = 1;

SELECT 'Memory: a column named like a nested subcolumn, declared before its parent';
CREATE TABLE dst_tn (id UInt32, `t.a` Tuple(b UInt8), t Tuple(a Tuple(b UInt8))) ENGINE = Memory;
INSERT INTO dst_tn VALUES (1, tuple(50), tuple(tuple(7)));
CREATE TABLE buf_tn (id UInt32, t Tuple(a Tuple(b UInt8)))
    ENGINE = Buffer(currentDatabase(), dst_tn, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
SELECT id, t.a.b, t.a FROM buf_tn;

SELECT 'Memory: differing type of the parent column';
CREATE TABLE dst_tc (id UInt32, t Tuple(a UInt16), `t.a` UInt8) ENGINE = Memory;
INSERT INTO dst_tc VALUES (2, tuple(300), 99);
CREATE TABLE buf_tc (id UInt32, t Tuple(a UInt8))
    ENGINE = Buffer(currentDatabase(), dst_tc, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
SELECT id, t.a, tupleElement(t, 'a') FROM buf_tc;

SELECT 'Unchanged: the destination has no parent column';
SET flatten_nested = 1;
CREATE TABLE dst_fn (id UInt32, n2 Nested(x UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO dst_fn VALUES (1, [1, 2]);
SET flatten_nested = 0;
CREATE TABLE buf_fn (id UInt32, n2 Nested(x UInt8))
    ENGINE = Buffer(currentDatabase(), dst_fn, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
SELECT id, n2.x FROM buf_fn;
SET flatten_nested = 1;

SELECT 'Unchanged: the Buffer declares the column itself';
CREATE TABLE bufs (id UInt32, s String, `s.size` UInt64)
    ENGINE = Buffer(currentDatabase(), dst, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
SELECT id, s.size, length(s) FROM bufs ORDER BY id;

SELECT 'Unchanged: subcolumns are read from a destination without such columns';
CREATE TABLE dst_ok (id UInt32, s String, n Nullable(UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO dst_ok VALUES (1, 'a', NULL), (2, 'abc', 5);
CREATE TABLE buf_ok (id UInt32, s String, n Nullable(UInt8))
    ENGINE = Buffer(currentDatabase(), dst_ok, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE src_ok (id UInt32, s String, n Nullable(UInt8)) ENGINE = Null;
CREATE MATERIALIZED VIEW mv_ok TO dst_ok (id UInt32, s String, n Nullable(UInt8)) AS SELECT * FROM src_ok;
SELECT id, s.size, n.null FROM buf_ok ORDER BY id;
SELECT id, s.size, n.null FROM mv_ok ORDER BY id;
-- Whether the destination read reads the whole column `n`, and whether `length(s)` is read as the subcolumn `s.size`.
-- `endsWith`: with parallel replicas the read is a branch of a `Union`, and its lines start with `│`.
SELECT 'buf_ok', countIf(endsWith(explain, 'Header: n Nullable(UInt8)')) > 0 FROM (EXPLAIN header = 1 SELECT n.null FROM buf_ok);
SELECT 'mv_ok', countIf(endsWith(explain, 'Header: n Nullable(UInt8)')) > 0 FROM (EXPLAIN header = 1 SELECT n.null FROM mv_ok);
SELECT 'buf_ok', countIf(endsWith(explain, 'Header: s.size UInt64')) > 0 FROM (EXPLAIN header = 1 SELECT length(s) FROM buf_ok SETTINGS optimize_functions_to_subcolumns = 1);
SELECT 'mv_ok', countIf(endsWith(explain, 'Header: s.size UInt64')) > 0 FROM (EXPLAIN header = 1 SELECT length(s) FROM mv_ok SETTINGS optimize_functions_to_subcolumns = 1);
SELECT 'buf', countIf(endsWith(explain, 'Header: n Nullable(UInt8)')) > 0 FROM (EXPLAIN header = 1 SELECT n.null FROM buf);
SELECT 'mv', countIf(endsWith(explain, 'Header: n Nullable(UInt8)')) > 0 FROM (EXPLAIN header = 1 SELECT n.null FROM mv);
SELECT 'buf', countIf(endsWith(explain, 'Header: s.size UInt64')) > 0 FROM (EXPLAIN header = 1 SELECT length(s) FROM buf SETTINGS optimize_functions_to_subcolumns = 1);
SELECT 'mv', countIf(endsWith(explain, 'Header: s.size UInt64')) > 0 FROM (EXPLAIN header = 1 SELECT length(s) FROM mv SETTINGS optimize_functions_to_subcolumns = 1);

SELECT 'Dynamic paths of a dotted column';
CREATE TABLE dst_j (id UInt32, j JSON, `j.a` JSON) ENGINE = MergeTree ORDER BY id;
INSERT INTO dst_j VALUES (1, '{"a":{"b":111}}', '{"b":222}');
CREATE TABLE buf_j (id UInt32, `j.a` JSON)
    ENGINE = Buffer(currentDatabase(), dst_j, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
CREATE TABLE src_j (id UInt32, `j.a` JSON) ENGINE = Null;
CREATE MATERIALIZED VIEW mv_j TO dst_j (id UInt32, `j.a` JSON) AS SELECT * FROM src_j;
SELECT id, j.a.b FROM buf_j;
SELECT id, j.a.b FROM mv_j;
SELECT id FROM buf_j WHERE j.a.b = 222;

-- Last: before the fix, this one aborted a debug build.
SELECT 'PREWHERE on a JSON path through the materialized view';
SELECT id FROM mv PREWHERE j.a = 'x2';
