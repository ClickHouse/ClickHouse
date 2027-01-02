-- A subcolumn name can be claimed by several columns: `j.m.size0` is the size of a Map column `j.m` and a path of a
-- JSON column `j`. The rules between the elements of a Tuple decide which column it belongs to, independently of the
-- declaration order, and SELECT, keys, partitions, TTL, merges and subqueries all read it from that column.

SELECT '-- a declared name beats a generated one: the JSON path, not the Map size';
DROP TABLE IF EXISTS t_map_first;
DROP TABLE IF EXISTS t_json_first;
CREATE TABLE t_map_first (id UInt64, `j.m` Map(String, UInt64), j JSON(`m.size0` UInt64)) ENGINE = MergeTree ORDER BY j.m.size0 SETTINGS index_granularity = 1;
CREATE TABLE t_json_first (id UInt64, j JSON(`m.size0` UInt64), `j.m` Map(String, UInt64)) ENGINE = MergeTree PARTITION BY j.m.size0 ORDER BY id;
INSERT INTO t_map_first VALUES (1, map('a', 1, 'b', 2, 'c', 3), '{"m":{"size0":1}}'), (2, map('a', 1), '{"m":{"size0":3}}'), (3, map('a', 1, 'b', 2), '{"m":{"size0":2}}');
INSERT INTO t_json_first (id, `j.m`, j) SELECT * FROM t_map_first;
SELECT 'select', groupArray(j.m.size0) FROM (SELECT j.m.size0 FROM t_map_first ORDER BY id);
SELECT 'primary key', count() FROM t_map_first WHERE j.m.size0 = 3 SETTINGS force_primary_key = 1;
SELECT 'no primary key', count() FROM t_map_first WHERE j.m.size0 = 3 SETTINGS use_primary_key = 0;
SELECT 'partition', groupArray((j.m.size0, _partition_id)) FROM (SELECT j.m.size0, _partition_id FROM t_json_first ORDER BY id);
SELECT 'reorder allowed';
ALTER TABLE t_map_first MODIFY COLUMN j JSON(`m.size0` UInt64) FIRST;
DETACH TABLE t_map_first SYNC;
ATTACH TABLE t_map_first;
SELECT 'after reorder', groupArray(j.m.size0) FROM (SELECT j.m.size0 FROM t_map_first ORDER BY id);
DROP TABLE t_map_first;
DROP TABLE t_json_first;

SELECT '-- the version of ReplacingMergeTree, on INSERT, in merges and with FINAL';
DROP TABLE IF EXISTS t_replacing_insert;
DROP TABLE IF EXISTS t_replacing_merge;
CREATE TABLE t_replacing_insert (id UInt64, `j.m` Map(String, UInt64), j JSON(`m.size0` UInt64)) ENGINE = ReplacingMergeTree(j.m.size0) ORDER BY id;
CREATE TABLE t_replacing_merge (id UInt64, v UInt8, j JSON(`m.size0` UInt64), `j.m` Map(String, UInt64)) ENGINE = ReplacingMergeTree(j.m.size0) ORDER BY id
    SETTINGS enable_vertical_merge_algorithm = 1, vertical_merge_algorithm_min_rows_to_activate = 1, vertical_merge_algorithm_min_columns_to_activate = 1;
INSERT INTO t_replacing_insert SETTINGS optimize_on_insert = 1 VALUES (1, map('a', 1, 'b', 2), '{"m":{"size0":1}}'), (1, map('c', 3), '{"m":{"size0":5}}');
INSERT INTO t_replacing_merge (id, `j.m`, j) SETTINGS optimize_on_insert = 0 VALUES (1, map('a', 1, 'b', 2), '{"m":{"size0":1}}');
INSERT INTO t_replacing_merge (id, `j.m`, j) SETTINGS optimize_on_insert = 0 VALUES (1, map('c', 3), '{"m":{"size0":5}}');
SELECT 'insert', length(`j.m`), j.m.size0 FROM t_replacing_insert;
SELECT 'final', length(`j.m`), j.m.size0 FROM t_replacing_merge FINAL;
ALTER TABLE t_replacing_merge UPDATE v = 1 WHERE 1 SETTINGS mutations_sync = 2;
OPTIMIZE TABLE t_replacing_merge FINAL;
SELECT 'merge', length(`j.m`), j.m.size0 FROM t_replacing_merge;
DROP TABLE t_replacing_insert;
DROP TABLE t_replacing_merge;

SELECT '-- the sign of CollapsingMergeTree, of two declared names the first one';
DROP TABLE IF EXISTS t_collapsing;
CREATE TABLE t_collapsing (id UInt64, `j.m` Tuple(s Int8), j JSON(`m.s` String)) ENGINE = CollapsingMergeTree(j.m.s) ORDER BY id;
INSERT INTO t_collapsing SETTINGS optimize_on_insert = 1 VALUES (1, tuple(1), '{"m":{"s":"x"}}'), (1, tuple(-1), '{"m":{"s":"y"}}'), (2, tuple(1), '{"m":{"s":"z"}}');
SELECT 'collapsing', groupArray(id) FROM t_collapsing;
CREATE TABLE t_collapsing_json_first (id UInt64, j JSON(`m.s` String), `j.m` Tuple(s Int8)) ENGINE = CollapsingMergeTree(j.m.s) ORDER BY id; -- { serverError BAD_TYPE_OF_FIELD }
DROP TABLE t_collapsing;

SELECT '-- a longer column declares a name that a shorter one generates';
DROP TABLE IF EXISTS t_tuple_first;
DROP TABLE IF EXISTS t_tuple_last;
CREATE TABLE t_tuple_first (a Tuple(b Array(UInt64)), `a.b` Tuple(size0 UInt64)) ENGINE = MergeTree ORDER BY a.b.size0 SETTINGS index_granularity = 1;
CREATE TABLE t_tuple_last (`a.b` Tuple(size0 UInt64), a Tuple(b Array(UInt64))) ENGINE = MergeTree ORDER BY a.b.size0 SETTINGS index_granularity = 1;
INSERT INTO t_tuple_first VALUES (tuple([1, 2, 3]), tuple(7)), (tuple([1]), tuple(9)), (tuple([1, 2]), tuple(8));
INSERT INTO t_tuple_last (a, `a.b`) SELECT * FROM t_tuple_first;
SELECT 'select', arraySort(groupArray(a.b.size0)) FROM t_tuple_first;
SELECT 'select', arraySort(groupArray(a.b.size0)) FROM t_tuple_last;
SELECT 'primary key', count() FROM t_tuple_first WHERE a.b.size0 = 9 SETTINGS force_primary_key = 1;
SELECT 'no primary key', count() FROM t_tuple_first WHERE a.b.size0 = 9 SETTINGS use_primary_key = 0;
DROP TABLE t_tuple_first;
DROP TABLE t_tuple_last;

SELECT '-- a generated name beats a dynamic one: the Map size, also in TTL and subqueries';
DROP TABLE IF EXISTS t_ttl_map_first;
DROP TABLE IF EXISTS t_ttl_json_first;
CREATE TABLE t_ttl_map_first (d DateTime, `j.m` Map(String, UInt64), j JSON) ENGINE = MergeTree ORDER BY j.m.size0 TTL d DELETE WHERE j.m.size0 = 2;
CREATE TABLE t_ttl_json_first (d DateTime, j JSON, `j.m` Map(String, UInt64)) ENGINE = MergeTree ORDER BY tuple() TTL d DELETE WHERE j.m.size0 = 2;
INSERT INTO t_ttl_map_first SELECT '2000-01-01', if(number % 2, map('a', 1, 'b', 2), map('a', 1)), if(number % 2, '{"m":{"size0":1}}', '{"m":{"size0":2}}') FROM numbers(10);
INSERT INTO t_ttl_json_first (d, `j.m`, j) SELECT * FROM t_ttl_map_first;
SELECT 'subquery', j.m.size0 FROM (SELECT '{"m":{"size0":5}}'::JSON AS j, map('a', 1, 'b', 2) AS `j.m`);
SELECT 'subquery', j.m.size0 FROM (SELECT map('a', 1, 'b', 2) AS `j.m`, '{"m":{"size0":5}}'::JSON AS j);
OPTIMIZE TABLE t_ttl_map_first FINAL;
OPTIMIZE TABLE t_ttl_json_first FINAL;
SELECT 'ttl', count(), groupUniqArray(length(`j.m`)) FROM t_ttl_map_first;
SELECT 'ttl', count(), groupUniqArray(length(`j.m`)) FROM t_ttl_json_first;
DROP TABLE t_ttl_map_first;
DROP TABLE t_ttl_json_first;

SELECT '-- of two dynamic names the most specific: the path of `a.b`';
DROP TABLE IF EXISTS t_dynamic;
DROP TABLE IF EXISTS t_dynamic_typed;
CREATE TABLE t_dynamic (`a.b` JSON, a JSON) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_dynamic_typed (a JSON(b JSON), `a.b` JSON) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_dynamic VALUES ('{"x":2}', '{"b":{"x":1}}');
INSERT INTO t_dynamic_typed VALUES ('{"b":{"x":1}}', '{"x":2}');
SELECT 'select', a.b.x, (SELECT a.b.x FROM (SELECT a, `a.b` FROM t_dynamic)) FROM t_dynamic;
SELECT 'select', a.b.x FROM t_dynamic_typed;
SELECT 'reorder allowed';
ALTER TABLE t_dynamic MODIFY COLUMN a JSON FIRST;
ALTER TABLE t_dynamic_typed MODIFY COLUMN `a.b` JSON FIRST;
SELECT 'after reorder', a.b.x FROM t_dynamic;
SELECT 'after reorder', a.b.x FROM t_dynamic_typed;
DROP TABLE t_dynamic;
DROP TABLE t_dynamic_typed;

SELECT '-- of two declared names the first one, and the order cannot change';
DROP TABLE IF EXISTS t_declared;
DROP TABLE IF EXISTS t_declared_ttl;
CREATE TABLE t_declared (`a.b` JSON(x UInt64), a JSON(`b.x` UInt64)) ENGINE = MergeTree ORDER BY a.b.x SETTINGS index_granularity = 1;
CREATE TABLE t_declared_ttl (d DateTime, `a.b` JSON(x UInt64), a JSON(`b.x` UInt64)) ENGINE = MergeTree ORDER BY tuple() TTL d DELETE WHERE a.b.x = 1;
INSERT INTO t_declared VALUES ('{"x":1}', '{"b":{"x":30}}'), ('{"x":2}', '{"b":{"x":20}}'), ('{"x":3}', '{"b":{"x":10}}');
INSERT INTO t_declared_ttl SELECT '2000-01-01', * FROM t_declared;
SELECT 'select', arraySort(groupArray(a.b.x)) FROM t_declared;
SELECT 'primary key', count() FROM t_declared WHERE a.b.x = 3 SETTINGS force_primary_key = 1;
SELECT 'no primary key', count() FROM t_declared WHERE a.b.x = 3 SETTINGS use_primary_key = 0;
OPTIMIZE TABLE t_declared_ttl FINAL;
SELECT 'ttl', groupArray(a.b.x) FROM (SELECT a.b.x FROM t_declared_ttl ORDER BY a.b.x);
ALTER TABLE t_declared MODIFY COLUMN a JSON(`b.x` UInt64) FIRST; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_declared ADD COLUMN y UInt8;
DETACH TABLE t_declared SYNC;
ATTACH TABLE t_declared;
SELECT 'after reattach', arraySort(groupArray(a.b.x)) FROM t_declared;
DROP TABLE t_declared;
DROP TABLE t_declared_ttl;

SELECT '-- an EPHEMERAL column never takes a name that a stored one registers';
DROP TABLE IF EXISTS t_ephemeral_first;
DROP TABLE IF EXISTS t_ephemeral_last;
CREATE TABLE t_ephemeral_first (j JSON(`m.size0` UInt64) EPHEMERAL, `j.m` Map(String, UInt64), d UInt64 DEFAULT j.m.size0) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_ephemeral_last (`j.m` Map(String, UInt64), j JSON(`m.size0` UInt64) EPHEMERAL, d UInt64 DEFAULT j.m.size0) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ephemeral_first (j, `j.m`) VALUES ('{"m":{"size0":7}}', map('a', 1, 'b', 2));
INSERT INTO t_ephemeral_last (j, `j.m`) VALUES ('{"m":{"size0":7}}', map('a', 1, 'b', 2));
SELECT 'ephemeral', j.m.size0, d FROM t_ephemeral_first;
SELECT 'ephemeral', j.m.size0, d FROM t_ephemeral_last;
DROP TABLE t_ephemeral_first;
DROP TABLE t_ephemeral_last;

-- A path of a JSON column is not registered: a DEFAULT expression takes the name that the EPHEMERAL column declares, and
-- a read, which does not see that column, takes the path with the index on it.
DROP TABLE IF EXISTS t_ephemeral_path;
CREATE TABLE t_ephemeral_path
(
    a JSON, `a.b` Tuple(x UInt64) EPHEMERAL, d UInt64 DEFAULT a.b.x,
    INDEX i JSONAllPaths(a) TYPE bloom_filter GRANULARITY 1
) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_ephemeral_path (a, `a.b`) VALUES ('{"b":{"x":7}}', tuple(9)), ('{"c":1}', tuple(8));
SELECT 'ephemeral', a.b.x, d FROM t_ephemeral_path WHERE a.b.x = 7;
SELECT 'ephemeral pruned', count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_ephemeral_path WHERE a.b.x = 7 SETTINGS use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0)
WHERE explain ILIKE '%Granules: 1/2%';
DROP TABLE t_ephemeral_path;

SELECT '-- of two EPHEMERAL columns, by the same rules';
DROP TABLE IF EXISTS t_ephemeral_two;
DROP TABLE IF EXISTS t_ephemeral_two_rev;
CREATE TABLE t_ephemeral_two (a JSON EPHEMERAL, `a.b` JSON EPHEMERAL, d String DEFAULT toString(a.b.x)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_ephemeral_two_rev (`a.b` JSON EPHEMERAL, a JSON EPHEMERAL, d String DEFAULT toString(a.b.x)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_ephemeral_two (a, `a.b`) VALUES ('{"b":{"x":1}}', '{"x":2}');
INSERT INTO t_ephemeral_two (a, `a.b`) SELECT '{"b":{"x":1}}'::JSON, '{"x":2}'::JSON;
INSERT INTO t_ephemeral_two_rev (a, `a.b`) VALUES ('{"b":{"x":1}}', '{"x":2}');
INSERT INTO t_ephemeral_two_rev (a, `a.b`) SELECT '{"b":{"x":1}}'::JSON, '{"x":2}'::JSON;
SELECT 'two ephemeral', groupArray(d) FROM t_ephemeral_two;
SELECT 'two ephemeral', groupArray(d) FROM t_ephemeral_two_rev;
DROP TABLE t_ephemeral_two;
DROP TABLE t_ephemeral_two_rev;

SELECT '-- a column named null';
DROP TABLE IF EXISTS t_null_first;
DROP TABLE IF EXISTS t_null_last;
CREATE TABLE t_null_first (`null` Tuple(m Array(UInt64)), `null.m` Tuple(size0 UInt64)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_null_last (`null.m` Tuple(size0 UInt64), `null` Tuple(m Array(UInt64))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_null_first VALUES (tuple([1, 2, 3]), tuple(5));
INSERT INTO t_null_last (`null`, `null.m`) SELECT * FROM t_null_first;
SELECT 'null', `null`.m.size0 FROM t_null_first;
SELECT 'null', `null`.m.size0 FROM t_null_last;
DROP TABLE t_null_first;
DROP TABLE t_null_last;

SELECT '-- a column with the exact name, and ALIAS columns';
DROP TABLE IF EXISTS t_exact;
CREATE TABLE t_exact
(
    j JSON(m UInt64), `j.m` UInt64,
    attribute Map(String, String), `attribute.values` Array(String) ALIAS ['alias'],
    a Tuple(b Array(UInt64)), `a.b` Tuple(size0 UInt64) ALIAS tuple(9),
    s String, js JSON ALIAS s::JSON
) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_exact (j, `j.m`, attribute, a, s) VALUES ('{"m":1}', 2, map('k', 'v'), tuple([1, 2]), '{"k":3}');
SELECT 'exact', j.m, attribute.values, a.b.size0, js.k FROM t_exact;
DROP TABLE t_exact;

SELECT '-- a row policy of a table read through a Merge table';
DROP TABLE IF EXISTS t_policy;
DROP TABLE IF EXISTS t_policy_merge;
CREATE TABLE t_policy (a Tuple(b Array(UInt64)), `a.b` Tuple(size0 UInt64) ALIAS tuple(9)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_policy VALUES (tuple([1, 2])), (tuple([1])), (tuple([3, 4]));
CREATE TABLE t_policy_merge AS t_policy ENGINE = Merge(currentDatabase(), '^t_policy$');
DROP ROW POLICY IF EXISTS p_06297 ON t_policy;
CREATE ROW POLICY p_06297 ON t_policy USING a.b.size0 = 2 TO ALL;
SELECT 'policy', (SELECT count() FROM t_policy), (SELECT count() FROM t_policy_merge);
DROP ROW POLICY p_06297 ON t_policy;
DROP TABLE t_policy_merge;
DROP TABLE t_policy;

SELECT '-- a skip index answers a name only for the column it is read from';
SET allow_suspicious_indices = 1;
DROP TABLE IF EXISTS t_index_json;
DROP TABLE IF EXISTS t_index_map;
CREATE TABLE t_index_json
(
    a JSON, `a.b` JSON,
    INDEX i1 (JSONAllPaths(a), JSONAllPaths(`a.b`)) TYPE bloom_filter GRANULARITY 1,
    INDEX i2 JSONAllPaths(a) TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX i3 JSONAllPaths(a) TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1,
    INDEX i4 JSONAllValues(a) TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1
) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
CREATE TABLE t_index_map
(
    a Map(String, UInt64), `a.key_1` Map(String, UInt64),
    INDEX k1 mapKeys(a) TYPE bloom_filter GRANULARITY 1,
    INDEX k2 mapKeys(a) TYPE text(tokenizer = 'array') GRANULARITY 1
) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1, share_nested_offsets = 0;
INSERT INTO t_index_json VALUES ('{"b": {"x": "u"}}', '{"y": "v"}');
INSERT INTO t_index_map VALUES (map('1', 11), map('foo', 55));
SELECT 'json', count() FROM t_index_json WHERE a.b.y = 'v';
SELECT 'json', count() FROM t_index_json WHERE a.b.y = 'v' SETTINGS use_skip_indexes = 0;
SELECT 'map', count() FROM t_index_map WHERE a.key_1.key_foo = 55;
SELECT 'map', count() FROM t_index_map WHERE a.key_1.key_foo = 55 SETTINGS use_skip_indexes = 0;
SELECT 'owned', count() FROM t_index_json WHERE a.c = 'w';
SELECT 'owned pruned', count() > 0 FROM (EXPLAIN indexes = 1 SELECT count() FROM t_index_json WHERE a.c = 'w' SETTINGS use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0)
WHERE explain ILIKE '%Granules: 0/1%';
DROP TABLE t_index_json;
DROP TABLE t_index_map;

SELECT '-- a column named like a typed path of another column is a claimant: the Map key, not a dynamic path';
DROP TABLE IF EXISTS t_typed_path_column;
DROP TABLE IF EXISTS t_typed_path_column_map_first;
CREATE TABLE t_typed_path_column (a JSON(b UInt64), `a.b` Map(String, String)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_typed_path_column_map_first (`a.b` Map(String, String), a JSON(b UInt64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_typed_path_column VALUES ('{"b":11}', map('x', 'value'));
INSERT INTO t_typed_path_column_map_first VALUES (map('x', 'value'), '{"b":11}');
SELECT 'select', a.b.key_x, toTypeName(a.b.key_x), t.a.b.key_x FROM t_typed_path_column AS t;
SELECT 'select', a.b.key_x, toTypeName(a.b.key_x) FROM t_typed_path_column_map_first;
SELECT 'subquery', a.b.key_x, toTypeName(a.b.key_x) FROM (SELECT * FROM t_typed_path_column);
SELECT 'where', count() FROM t_typed_path_column WHERE a.b.key_x = 'value';
DROP TABLE t_typed_path_column;
DROP TABLE t_typed_path_column_map_first;

SELECT '-- ignoring case: what follows a JSON column is read as written, and the real name decides which column has it';
-- A replica resolves the query text ignoring case too, so `h.b.X` and `h.B.X` of one query collide there.
SET enable_parallel_replicas = 0;
DROP TABLE IF EXISTS t_case;
DROP TABLE IF EXISTS t_case_collision;
CREATE TABLE t_case
(
    a JSON, `a.b` Tuple(x UInt64),
    j JSON, `j.b` JSON,
    c Tuple(b Array(UInt64)), `c.b` Tuple(size0 UInt64),
    d JSON, `d.b` Tuple(X UInt64),
    e Tuple(`B.X` UInt64) ALIAS tuple(13), `e.b` JSON,
    f Tuple(B Array(UInt64)), `f.B` Tuple(size0 UInt64),
    g Tuple(b Tuple(X UInt64)) ALIAS tuple(tuple(16)), `g.b` Tuple(X UInt64),
    h JSON(`B.X` UInt64), `h.b` JSON,
    i JSON(`b.x` UInt64), `i.B` Tuple(x UInt64)
) ENGINE = MergeTree ORDER BY tuple() SETTINGS share_nested_offsets = 0;
CREATE TABLE t_case_collision (k JSON, `k.b` Tuple(x UInt64), `k.B` Tuple(x UInt64)) ENGINE = Memory;
INSERT INTO t_case VALUES ('{"b":{"x":1},"B":{"X":2}}', tuple(3), '{"b":{"x":4},"B":{"x":5}}', '{"x":6,"X":7}', tuple([1, 2]), tuple(8), '{"b":{"X":9},"B":{"X":10}}', tuple(11), '{"x":12}', tuple([1, 2]), tuple(14), tuple(15), '{"B":{"X":17}}', '{"X":18}', '{"b":{"x":19}}', tuple(20));
INSERT INTO t_case_collision VALUES ('{"b":{"x":21},"B":{"x":22}}', tuple(23), tuple(24));
SELECT 'select', a.b.x, A.B.X, j.b.x, J.b.X, J.B.x, c.b.size0, C.B.SIZE0, d.b.X, D.B.X, e.b.x, E.B.x, f.B.size0, f.b.size0, g.b.X, g.b.x FROM t_case SETTINGS enable_case_insensitive_syntax = 1;
SELECT 'subquery', a.b.x, A.B.X, j.b.x, J.b.X, J.B.x, c.b.size0, C.B.SIZE0, d.b.X, D.B.X, e.b.x, E.B.x, f.B.size0, f.b.size0, g.b.X, g.b.x FROM (SELECT * FROM t_case) SETTINGS enable_case_insensitive_syntax = 1;
SELECT 'select', h.B.X, H.B.X, h.b.X, i.b.x, I.B.x, toTypeName((h.B.X, i.b.x, i.B.x)) FROM t_case SETTINGS enable_case_insensitive_syntax = 1;
SELECT 'subquery', h.B.X, H.B.X, h.b.X, i.b.x, I.B.x, toTypeName((h.B.X, i.b.x, i.B.x)) FROM (SELECT * FROM t_case) SETTINGS enable_case_insensitive_syntax = 1;
SELECT 'select', k.b.x, K.B.x, toTypeName((k.b.x, k.B.x)) FROM t_case_collision SETTINGS enable_case_insensitive_syntax = 1;
SELECT 'subquery', k.b.x, K.B.x, toTypeName((k.b.x, k.B.x)) FROM (SELECT * FROM t_case_collision) SETTINGS enable_case_insensitive_syntax = 1;
DROP TABLE t_case;
DROP TABLE t_case_collision;
