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
SELECT 'primary key', count() FROM t_map_first WHERE j.m.size0 = 3;
SELECT 'no primary key', count() FROM t_map_first WHERE j.m.size0 = 3 SETTINGS use_primary_key = 0;
SELECT 'partition', groupArray((j.m.size0, _partition_id)) FROM (SELECT j.m.size0, _partition_id FROM t_json_first ORDER BY id);
SELECT 'reorder allowed';
ALTER TABLE t_map_first MODIFY COLUMN j JSON(`m.size0` UInt64) FIRST;
DETACH TABLE t_map_first;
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
INSERT INTO t_tuple_first VALUES (tuple([1, 2, 3]), tuple(1)), (tuple([1]), tuple(3)), (tuple([1, 2]), tuple(2));
INSERT INTO t_tuple_last (a, `a.b`) SELECT * FROM t_tuple_first;
SELECT 'select', groupArray(a.b.size0) FROM t_tuple_first;
SELECT 'select', groupArray(a.b.size0) FROM t_tuple_last;
SELECT 'primary key', count() FROM t_tuple_first WHERE a.b.size0 = 3;
SELECT 'no primary key', count() FROM t_tuple_first WHERE a.b.size0 = 3 SETTINGS use_primary_key = 0;
DROP TABLE t_tuple_first;
DROP TABLE t_tuple_last;

SELECT '-- a generated name beats a dynamic one: the Map size, also in TTL and subqueries';
DROP TABLE IF EXISTS t_ttl_map_first;
DROP TABLE IF EXISTS t_ttl_json_first;
CREATE TABLE t_ttl_map_first (d DateTime, `j.m` Map(String, UInt64), j JSON) ENGINE = MergeTree ORDER BY j.m.size0 TTL d DELETE WHERE j.m.size0 = 2;
CREATE TABLE t_ttl_json_first (d DateTime, j JSON, `j.m` Map(String, UInt64)) ENGINE = MergeTree ORDER BY tuple() TTL d DELETE WHERE j.m.size0 = 2;
INSERT INTO t_ttl_map_first SELECT '2000-01-01', if(number % 2, map('a', 1, 'b', 2), map('a', 1)), if(number % 2, '{"m":{"size0":1}}', '{"m":{"size0":2}}') FROM numbers(10);
INSERT INTO t_ttl_json_first (d, `j.m`, j) SELECT * FROM t_ttl_map_first;
SELECT 'subquery', groupUniqArray(j.m.size0) FROM (SELECT j, `j.m` FROM t_ttl_map_first WHERE length(`j.m`) = 2);
SELECT 'subquery', groupUniqArray(j.m.size0) FROM (SELECT `j.m`, j FROM t_ttl_map_first WHERE length(`j.m`) = 2);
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
SELECT 'select', groupArray(a.b.x) FROM t_declared;
SELECT 'primary key', count() FROM t_declared WHERE a.b.x = 3;
SELECT 'no primary key', count() FROM t_declared WHERE a.b.x = 3 SETTINGS use_primary_key = 0;
OPTIMIZE TABLE t_declared_ttl FINAL;
SELECT 'ttl', groupArray(a.b.x) FROM (SELECT a.b.x FROM t_declared_ttl ORDER BY a.b.x);
ALTER TABLE t_declared MODIFY COLUMN a JSON(`b.x` UInt64) FIRST; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_declared ADD COLUMN y UInt8;
DETACH TABLE t_declared;
ATTACH TABLE t_declared;
SELECT 'after reattach', groupArray(a.b.x) FROM t_declared;
DROP TABLE t_declared;
DROP TABLE t_declared_ttl;

SELECT '-- an EPHEMERAL column never takes a name from a stored one';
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
