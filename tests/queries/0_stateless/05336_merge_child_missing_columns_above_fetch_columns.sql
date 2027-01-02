-- A `Merge` child that lacks a column computes the query with the column's default. With a `Distributed`
-- child the `Merge` is read above `FetchColumns`, and every value must equal the one of the same query
-- over the same children without `Distributed`.

CREATE TABLE t_a (id UInt64, a UInt8, b UInt8, i Int64, s String, n Nullable(UInt8), arr Array(UInt8), lc LowCardinality(String)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_b (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_a VALUES (1, 5, 5, 5, 'x', 7, [1], 'y');
INSERT INTO t_b VALUES (10), (11);
CREATE TABLE t_dist_a AS t_a ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_a);
CREATE TABLE t_dist_b AS t_b ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_b);

-- `(a|dist_b)`: the `Distributed` child lacks the columns; `(dist_a|b)`: the `MergeTree` child does.
SELECT 'min', min(a), min(b), count() FROM merge(currentDatabase(), '^t_(a|dist_b)$');
SELECT 'min', min(a), min(b), count() FROM merge(currentDatabase(), '^t_(dist_a|b)$');
SELECT 'avg', avg(a), avg(b) FROM merge(currentDatabase(), '^t_(a|dist_b)$');
SELECT 'avg', avg(a), avg(b) FROM merge(currentDatabase(), '^t_(dist_a|b)$');
SELECT 'uniq', uniqExact(a), uniqExact(b) FROM merge(currentDatabase(), '^t_(a|dist_b)$');
SELECT 'uniq', uniqExact(a), uniqExact(b) FROM merge(currentDatabase(), '^t_(dist_a|b)$');
SELECT 'distinct', count(DISTINCT a), count(DISTINCT b) FROM merge(currentDatabase(), '^t_(a|dist_b)$');
SELECT 'distinct', count(DISTINCT a), count(DISTINCT b) FROM merge(currentDatabase(), '^t_(dist_a|b)$');
SELECT 'fuse', sum(id + a), avg(id + b) FROM merge(currentDatabase(), '^t_(a|dist_b)$') SETTINGS optimize_syntax_fuse_functions = 1;
SELECT 'fuse', sum(id + a), avg(id + b) FROM merge(currentDatabase(), '^t_(dist_a|b)$') SETTINGS optimize_syntax_fuse_functions = 1;
SELECT 'expr', sum(a * b), count(a), min(a + 1) FROM merge(currentDatabase(), '^t_(a|dist_b)$');
SELECT 'expr', sum(a * b), count(a), min(a + 1) FROM merge(currentDatabase(), '^t_(dist_a|b)$');
SELECT 'fold', min(a * b), min(a * a), count(a * b), count(b * b) FROM merge(currentDatabase(), '^t_(a|dist_b)$');
SELECT 'fold', min(a * b), min(a * a), count(a * b), count(b * b) FROM merge(currentDatabase(), '^t_(dist_a|b)$');
SELECT 'types', min(i), min(s), max(n), countIf(n IS NULL), groupArraySorted(10)(arr), min(lc) FROM merge(currentDatabase(), '^t_(a|dist_b)$');
SELECT 'types', min(i), min(s), max(n), countIf(n IS NULL), groupArraySorted(10)(arr), min(lc) FROM merge(currentDatabase(), '^t_(dist_a|b)$');
SELECT 'having', id FROM merge(currentDatabase(), '^t_(a|dist_b)$') GROUP BY id HAVING min(a) = 0 AND min(b) = 0 ORDER BY id;
SELECT 'having', id FROM merge(currentDatabase(), '^t_(dist_a|b)$') GROUP BY id HAVING min(a) = 0 AND min(b) = 0 ORDER BY id;
SELECT 'where', countIf(a = 5), countIf(a = 0) FROM merge(currentDatabase(), '^t_(a|dist_b)$') WHERE id > 0;
SELECT 'where', countIf(a = 5), countIf(a = 0) FROM merge(currentDatabase(), '^t_(dist_a|b)$') WHERE id > 0;
SELECT 'filter', count() FROM merge(currentDatabase(), '^t_(a|dist_b)$') WHERE a = 5;
SELECT 'filter', count() FROM merge(currentDatabase(), '^t_(dist_a|b)$') WHERE a = 5;
SELECT 'filter', count() FROM merge(currentDatabase(), '^t_(a|dist_b)$') WHERE a = 0;
SELECT 'filter', count() FROM merge(currentDatabase(), '^t_(dist_a|b)$') WHERE a = 0;
-- A filter over a missing column still prunes the child that lacks the column.
SELECT 'prune', count(), min(id) FROM merge(currentDatabase(), '^t_(a|dist_b)$') WHERE a = 5 SETTINGS max_rows_to_read = 1;
SELECT 'prune', count(), min(id) FROM merge(currentDatabase(), '^t_(dist_a|b)$') WHERE a = 5 SETTINGS max_rows_to_read = 1;

-- Columns of a subquery over the `Merge`.
SELECT 'rows', arraySort(groupArray((id, a, b))) FROM (SELECT id, a, b FROM merge(currentDatabase(), '^t_(a|dist_b)$') ORDER BY id);
SELECT 'rows', arraySort(groupArray((id, a, b))) FROM (SELECT id, a, b FROM merge(currentDatabase(), '^t_(dist_a|b)$') ORDER BY id);
SELECT 'rows expr', arraySort(groupArray((id, y))) FROM (SELECT id, a + 1 AS y FROM merge(currentDatabase(), '^t_(a|dist_b)$') ORDER BY id);
SELECT 'rows expr', arraySort(groupArray((id, y))) FROM (SELECT id, a + 1 AS y FROM merge(currentDatabase(), '^t_(dist_a|b)$') ORDER BY id);
SELECT 'rows null', arraySort(groupArray((id, n.null))) FROM (SELECT id, n.null FROM merge(currentDatabase(), '^t_(a|dist_b)$') ORDER BY id);
SELECT 'rows null', arraySort(groupArray((id, n.null))) FROM (SELECT id, n.null FROM merge(currentDatabase(), '^t_(dist_a|b)$') ORDER BY id);

-- The default of a subcolumn and of a key that is an expression over a missing column.
SELECT 'null', id, n.null FROM merge(currentDatabase(), '^t_(a|dist_b)$') ORDER BY id;
SELECT 'null', id, n.null FROM merge(currentDatabase(), '^t_(dist_a|b)$') ORDER BY id;
SELECT 'key', id, a + 1 AS y, count() FROM merge(currentDatabase(), '^t_(dist_a|b)$') GROUP BY id, y ORDER BY id;

-- An expression over a missing column and a constant folded for the whole query.
SELECT 'const', id, now() + a > '2000-01-01 00:00:00', today() + a > '2000-01-01', concat(timezone(), toString(a)) FROM merge(currentDatabase(), '^t_(a|dist_b)$') ORDER BY id SETTINGS session_timezone = 'Asia/Tokyo';
SELECT 'const', id, now() + a > '2000-01-01 00:00:00', today() + a > '2000-01-01', concat(timezone(), toString(a)) FROM merge(currentDatabase(), '^t_(dist_a|b)$') ORDER BY id SETTINGS session_timezone = 'Asia/Tokyo';

-- Expressions over missing columns that fold to constants.
SELECT 'folded', a, b, a + 1, b + 2 FROM merge(currentDatabase(), '^t_(a|dist_b)$') ORDER BY ALL;
SELECT 'folded', a, b, a + 1, b + 2 FROM merge(currentDatabase(), '^t_(dist_a|b)$') ORDER BY ALL;

-- Expressions over missing columns that fold partly.
SELECT 'partial', id, a + 1 AS y, id * (a + 1) AS z FROM merge(currentDatabase(), '^t_(a|dist_b)$') ORDER BY id;
SELECT 'partial', id, a + 1 AS y, id * (a + 1) AS z FROM merge(currentDatabase(), '^t_(dist_a|b)$') ORDER BY id;
SELECT 'partial', a + 1 AS y, id * (a + 1) AS z FROM merge(currentDatabase(), '^t_(a|dist_b)$') ORDER BY z;
SELECT 'partial', a + 1 AS y, id * (a + 1) AS z FROM merge(currentDatabase(), '^t_(dist_a|b)$') ORDER BY z;
SELECT 'partial', id, a IN (0, 7), id * (a IN (0, 7)) FROM merge(currentDatabase(), '^t_(a|dist_b)$') ORDER BY id;
SELECT 'partial', id, a IN (0, 7), id * (a IN (0, 7)) FROM merge(currentDatabase(), '^t_(dist_a|b)$') ORDER BY id;

-- Expressions that fold through a constant argument or a constant set.
SELECT 'short', a, b, if(a = 0, 1, id) FROM merge(currentDatabase(), '^t_(a|dist_b)$') ORDER BY ALL;
SELECT 'short', a, b, if(a = 0, 1, id) FROM merge(currentDatabase(), '^t_(dist_a|b)$') ORDER BY ALL;
SELECT 'short', a, b, a = 0 OR id > 4 FROM merge(currentDatabase(), '^t_(a|dist_b)$') ORDER BY ALL;
SELECT 'short', a, b, a = 0 OR id > 4 FROM merge(currentDatabase(), '^t_(dist_a|b)$') ORDER BY ALL;
SELECT 'short', a, b, id * (a IN (0, 7)) FROM merge(currentDatabase(), '^t_(a|dist_b)$') ORDER BY ALL;
SELECT 'short', a, b, id * (a IN (0, 7)) FROM merge(currentDatabase(), '^t_(dist_a|b)$') ORDER BY ALL;

-- Expressions that guard against the default of a missing column.
SELECT 'guard', if(a = 0, 1, intDiv(id, a)) FROM merge(currentDatabase(), '^t_(a|dist_b)$') ORDER BY ALL;
SELECT 'guard', if(a = 0, 1, intDiv(id, a)) FROM merge(currentDatabase(), '^t_(dist_a|b)$') ORDER BY ALL;
SELECT 'guard', sum(if(a = 0, 1, intDiv(id, a))) FROM merge(currentDatabase(), '^t_(a|dist_b)$');
SELECT 'guard', sum(if(a = 0, 1, intDiv(id, a))) FROM merge(currentDatabase(), '^t_(dist_a|b)$');

-- `arrayJoin` over each of two missing columns expands on its own.
SELECT 'arrayjoin', count(arrayJoin([a, a + 1])), count(arrayJoin([b, b + 1])) FROM merge(currentDatabase(), '^t_(a|dist_b)$');
SELECT 'arrayjoin', count(arrayJoin([a, a + 1])), count(arrayJoin([b, b + 1])) FROM merge(currentDatabase(), '^t_(dist_a|b)$');
SELECT 'arrayjoin', count() FROM merge(currentDatabase(), '^t_(a|dist_b)$') WHERE arrayJoin([a, a + 1]) >= 0 AND arrayJoin([b, b + 1]) >= 0;
SELECT 'arrayjoin', count() FROM merge(currentDatabase(), '^t_(dist_a|b)$') WHERE arrayJoin([a, a + 1]) >= 0 AND arrayJoin([b, b + 1]) >= 0;
-- A filter and the rest of the query share one `arrayJoin` over a missing column.
SELECT 'arrayjoin', arrayJoin([a, a + 1]) AS x FROM merge(currentDatabase(), '^t_(a|dist_b)$') WHERE x = 1 ORDER BY x;
SELECT 'arrayjoin', arrayJoin([a, a + 1]) AS x FROM merge(currentDatabase(), '^t_(dist_a|b)$') WHERE x = 1 ORDER BY x;
SELECT 'arrayjoin', count(arrayJoin([a, a + 1])) FROM merge(currentDatabase(), '^t_(a|dist_b)$') WHERE arrayJoin([a, a + 1]) = 1;
SELECT 'arrayjoin', count(arrayJoin([a, a + 1])) FROM merge(currentDatabase(), '^t_(dist_a|b)$') WHERE arrayJoin([a, a + 1]) = 1;

-- They also share a call whose lambda is not deterministic, even if only an expression over that call reads a missing column.
CREATE TABLE t_e (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_e SELECT number + 1 FROM numbers(1000);
CREATE TABLE t_dist_e AS t_e ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_e);
SELECT 'lambda', countIf(v != [0]), count() > 0 FROM (SELECT arrayMap(x -> rand(x) % 2 + a, [id]) AS v FROM merge(currentDatabase(), '^t_(a|dist_e)$') WHERE v = [0]);
SELECT 'lambda', countIf(v != [0]), count() > 0 FROM (SELECT arrayMap(x -> rand(x) % 2 + a, [id]) AS v FROM merge(currentDatabase(), '^t_(dist_a|e)$') WHERE v = [0]);
SELECT 'lambda', countIf(v != 0), count() > 0 FROM (SELECT if(a = 0, arrayMap(x -> rand(x) % 2, [id])[1], 1) AS v FROM merge(currentDatabase(), '^t_(a|dist_e)$') WHERE v = 0);
SELECT 'lambda', countIf(v != 0), count() > 0 FROM (SELECT if(a = 0, arrayMap(x -> rand(x) % 2, [id])[1], 1) AS v FROM merge(currentDatabase(), '^t_(dist_a|e)$') WHERE v = 0);
-- Such a filter still prunes the child that lacks the column.
SELECT 'prune', count(), min(id) FROM merge(currentDatabase(), '^t_(a|dist_e)$') WHERE a = 5 AND rand() >= 0 SETTINGS max_rows_to_read = 1;
SELECT 'prune', count(), min(id) FROM merge(currentDatabase(), '^t_(dist_a|e)$') WHERE a = 5 AND rand() >= 0 SETTINGS max_rows_to_read = 1;

-- Grouping and `LIMIT BY` keys over missing columns.
SELECT 'group', a + 1 AS y, count() FROM merge(currentDatabase(), '^t_(a|dist_b)$') GROUP BY y ORDER BY y;
SELECT 'group', a + 1 AS y, count() FROM merge(currentDatabase(), '^t_(dist_a|b)$') GROUP BY y ORDER BY y;
SELECT 'group', if(a = 0, 1, id) AS y, count() FROM merge(currentDatabase(), '^t_(a|dist_b)$') GROUP BY y ORDER BY y;
SELECT 'group', if(a = 0, 1, id) AS y, count() FROM merge(currentDatabase(), '^t_(dist_a|b)$') GROUP BY y ORDER BY y;
SELECT 'limit by', id, a + 1 AS y FROM merge(currentDatabase(), '^t_(a|dist_b)$') ORDER BY a, id LIMIT 1 BY id;
SELECT 'limit by', id, a + 1 AS y FROM merge(currentDatabase(), '^t_(dist_a|b)$') ORDER BY a, id LIMIT 1 BY id;

-- Long constants, which a `Distributed` child receives as scalars.
SELECT 'scalar', if(toString(a) = repeat('x', 300), 1, 2) AS x, if(toString(b) = repeat('x', 300), 1, 2) AS y, count() FROM merge(currentDatabase(), '^t_(a|dist_b)$') GROUP BY x, y ORDER BY x, y;
SELECT 'scalar', if(toString(a) = repeat('x', 300), 1, 2) AS x, if(toString(b) = repeat('x', 300), 1, 2) AS y, count() FROM merge(currentDatabase(), '^t_(dist_a|b)$') GROUP BY x, y ORDER BY x, y;
SELECT 'scalar', a + 1, b + 1, count() FROM merge(currentDatabase(), '^t_(a|dist_b)$') GROUP BY a + 1, b + 1 ORDER BY ALL SETTINGS optimize_const_name_size = 0;
SELECT 'scalar', a + 1, b + 1, count() FROM merge(currentDatabase(), '^t_(dist_a|b)$') GROUP BY a + 1, b + 1 ORDER BY ALL SETTINGS optimize_const_name_size = 0;
SELECT 'scalar', groupArraySorted(10)(a), groupArraySorted(10)(b) FROM merge(currentDatabase(), '^t_(a|dist_b)$') SETTINGS optimize_const_name_size = 0;
SELECT 'scalar', groupArraySorted(10)(a), groupArraySorted(10)(b) FROM merge(currentDatabase(), '^t_(dist_a|b)$') SETTINGS optimize_const_name_size = 0;

-- `grouping` over missing columns: the child's analyzer rebuilds the specializations of `GROUPING SETS`, `ROLLUP` and `CUBE`.
SELECT 'grouping sets', a, b, grouping(a, b), count() FROM merge(currentDatabase(), '^t_(a|dist_b)$') GROUP BY GROUPING SETS ((a, b), (a), ()) ORDER BY ALL;
SELECT 'grouping sets', a, b, grouping(a, b), count() FROM merge(currentDatabase(), '^t_(dist_a|b)$') GROUP BY GROUPING SETS ((a, b), (a), ()) ORDER BY ALL;
SELECT 'rollup', a, b, grouping(a, b), count() FROM merge(currentDatabase(), '^t_(a|dist_b)$') GROUP BY ROLLUP(a, b) ORDER BY ALL;
SELECT 'rollup', a, b, grouping(a, b), count() FROM merge(currentDatabase(), '^t_(dist_a|b)$') GROUP BY ROLLUP(a, b) ORDER BY ALL;
SELECT 'cube', a, b, grouping(a, b), count() FROM merge(currentDatabase(), '^t_(a|dist_b)$') GROUP BY CUBE(a, b) ORDER BY ALL;
SELECT 'cube', a, b, grouping(a, b), count() FROM merge(currentDatabase(), '^t_(dist_a|b)$') GROUP BY CUBE(a, b) ORDER BY ALL;

-- A subcolumn that a child derives from its column of another type, next to missing columns, also in a subquery.
CREATE TABLE t_r (a UInt8, b UInt8, n Nullable(UInt8)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_s (n UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_r VALUES (5, 5, NULL);
INSERT INTO t_s VALUES (1), (2);
CREATE TABLE t_dist_r AS t_r ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_r);
CREATE TABLE t_dist_s AS t_s ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_s);
SELECT 'subcolumn', min(a), min(b), min(n.null), count() FROM merge(currentDatabase(), '^t_(r|dist_s)$');
SELECT 'subcolumn', min(a), min(b), min(n.null), count() FROM merge(currentDatabase(), '^t_(dist_r|s)$');
SELECT 'subcolumn', * FROM (SELECT min(a), min(b), min(n.null), count() FROM merge(currentDatabase(), '^t_(r|dist_s)$'));
SELECT 'subcolumn', * FROM (SELECT min(a), min(b), min(n.null), count() FROM merge(currentDatabase(), '^t_(dist_r|s)$'));
-- A column that a child aggregates cast to its `Merge` type, next to missing columns.
SELECT 'cast', min(a), min(b), min(n.null), min(n), count() FROM merge(currentDatabase(), '^t_(r|dist_s)$');
SELECT 'cast', min(a), min(b), min(n.null), min(n), count() FROM merge(currentDatabase(), '^t_(dist_r|s)$');
SELECT 'cast', * FROM (SELECT min(a), min(b), min(n), count() FROM merge(currentDatabase(), '^t_(r|dist_s)$'));
SELECT 'cast', * FROM (SELECT min(a), min(b), min(n), count() FROM merge(currentDatabase(), '^t_(dist_r|s)$'));

-- A `Merge` table with a single `Distributed` child is read at `Complete`.
CREATE TABLE t_m1 (id UInt64, a UInt8, b UInt8) ENGINE = Merge(currentDatabase(), '^t_dist_b$');
SELECT 'complete', min(a), min(b), count() FROM t_m1;

-- A `Buffer` child plans its buffers itself.
CREATE TABLE t_c (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_c VALUES (20);
CREATE TABLE t_dist_c AS t_c ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_c);
CREATE TABLE t_buf_c AS t_c ENGINE = Buffer(currentDatabase(), t_dist_c, 1, 100000, 100000, 1000000, 1000000, 1000000000, 1000000000);
INSERT INTO t_buf_c VALUES (21);
SELECT 'buffer', min(a), min(b), count() FROM merge(currentDatabase(), '^t_(dist_a|buf_c)$');
SELECT 'buffer fuse', sum(id + a), avg(id + b) FROM merge(currentDatabase(), '^t_(dist_a|buf_c)$') SETTINGS optimize_syntax_fuse_functions = 1;

-- A nested `Merge` child.
CREATE TABLE t_nested (id UInt64) ENGINE = Merge(currentDatabase(), '^t_(dist_b|c)$');
SELECT 'nested', sum(id + a), avg(id + b) FROM merge(currentDatabase(), '^t_(dist_a|nested)$') SETTINGS optimize_syntax_fuse_functions = 1;
SELECT 'nested', sum(id + a), avg(id + b) FROM merge(currentDatabase(), '^t_(a|nested)$') SETTINGS optimize_syntax_fuse_functions = 1;

-- A view child analyzes its own query with every pass.
CREATE VIEW t_v_b AS SELECT id, _shard_num AS shard FROM t_dist_b;
SELECT 'view', id, a, shard FROM merge(currentDatabase(), '^t_(dist_a|v_b)$') ORDER BY id;
SELECT 'view', id, a, shard FROM merge(currentDatabase(), '^t_(dist_a|v_b)$') ORDER BY id SETTINGS analyzer_inline_views = 1;

DROP TABLE t_v_b;
DROP TABLE t_nested;
DROP TABLE t_buf_c;
DROP TABLE t_dist_c;
DROP TABLE t_c;
DROP TABLE t_m1;
DROP TABLE t_dist_s;
DROP TABLE t_dist_r;
DROP TABLE t_s;
DROP TABLE t_r;
DROP TABLE t_dist_e;
DROP TABLE t_e;
DROP TABLE t_dist_b;
DROP TABLE t_dist_a;
DROP TABLE t_b;
DROP TABLE t_a;
