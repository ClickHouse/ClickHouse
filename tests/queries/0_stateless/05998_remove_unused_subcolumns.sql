-- a column that a subquery returns whole is read as the subcolumns the outer query uses

-- the checks print the sorted columns of the read step, their order depends on settings
SET optimize_move_to_prewhere = 0, optimize_read_in_order = 0, query_plan_optimize_lazy_materialization = 0, enable_parallel_replicas = 0;
-- the subqueries are kept as they are, so the checks test this query plan optimization only
SET optimize_push_subcolumns_into_subqueries = 0;

DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS tab_replacing;
DROP TABLE IF EXISTS tab_summing;
DROP TABLE IF EXISTS tab_mutated;
DROP TABLE IF EXISTS tab_nested;
DROP TABLE IF EXISTS tab_nullable;
DROP TABLE IF EXISTS tab_shadow;
DROP VIEW IF EXISTS v;

CREATE TABLE tab (id UInt64, t Tuple(a UInt64, b String), data JSON, arr Array(UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab SELECT number, (number, toString(number)), toJSONString(map('a', number)), range(number) FROM numbers(5);
CREATE VIEW v AS SELECT * FROM tab;
CREATE TABLE tab_nested (id UInt64, tt Tuple(x Tuple(a UInt64, b String), y UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_nested SELECT number, ((number, toString(number)), 1) FROM numbers(3);

SELECT 'subquery';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.a FROM (SELECT * FROM tab)) WHERE explain LIKE '% Output: %';
SELECT t.a FROM (SELECT * FROM tab) ORDER BY ALL;

SELECT 'view';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.a FROM v) WHERE explain LIKE '% Output: %';
SELECT t.a FROM v ORDER BY ALL;

SELECT 'cte';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 WITH c AS (SELECT * FROM tab) SELECT t.b FROM c) WHERE explain LIKE '% Output: %';
WITH c AS (SELECT * FROM tab) SELECT t.b FROM c ORDER BY ALL;

SELECT 'two subcolumns';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.b, t.a + 1 FROM (SELECT * FROM tab)) WHERE explain LIKE '% Output: %';
SELECT t.b, t.a + 1 FROM (SELECT * FROM tab) ORDER BY ALL;

SELECT 'json path';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT data.a FROM (SELECT * FROM tab)) WHERE explain LIKE '% Output: %';
SELECT toUInt64(data.a) AS x FROM (SELECT * FROM tab) ORDER BY x;

SELECT 'renamed column';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT x.a FROM (SELECT t AS x FROM tab)) WHERE explain LIKE '% Output: %';
SELECT x.a FROM (SELECT t AS x FROM tab) ORDER BY ALL;

SELECT 'filters';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.b FROM (SELECT * FROM tab WHERE id > 1) WHERE t.a < 4) WHERE explain LIKE '% Output: %';
SELECT t.b FROM (SELECT * FROM tab WHERE id > 1) WHERE t.a < 4 ORDER BY ALL;

SELECT 'sorting and limit';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.a FROM (SELECT * FROM tab ORDER BY id DESC LIMIT 2)) WHERE explain LIKE '% Output: %';
SELECT t.a FROM (SELECT * FROM tab ORDER BY id DESC LIMIT 2);

SELECT 'offset';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.a FROM (SELECT * FROM tab ORDER BY id DESC OFFSET 3)) WHERE explain LIKE '% Output: %';
SELECT t.a FROM (SELECT * FROM tab ORDER BY id DESC OFFSET 3);

SELECT 'two levels';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.a FROM (SELECT * FROM (SELECT * FROM tab WHERE id > 1) ORDER BY id LIMIT 2)) WHERE explain LIKE '% Output: %';
SELECT t.a FROM (SELECT * FROM (SELECT * FROM tab WHERE id > 1) ORDER BY id LIMIT 2);

SELECT 'the whole column is needed too';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.a, t FROM (SELECT * FROM tab)) WHERE explain LIKE '% Output: %';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.a FROM (SELECT * FROM tab ORDER BY t LIMIT 2)) WHERE explain LIKE '% Output: %';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.a FROM (SELECT * FROM tab WHERE t != (0, '0'))) WHERE explain LIKE '% Output: %';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.a FROM (SELECT * FROM tab PREWHERE t != (0, '0'))) WHERE explain LIKE '% Output: %';
SELECT t.a FROM (SELECT * FROM tab PREWHERE t != (0, '0')) ORDER BY ALL;
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT arr.size0, x FROM (SELECT arr, arrayJoin(arr) AS x FROM tab)) WHERE explain LIKE '% Output: %';
SELECT sum(arr.size0) FROM (SELECT arr, arrayJoin(arr) FROM tab);

SELECT 'the subquery reads the subcolumn itself';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.a AS x, t.b AS y FROM (SELECT * FROM tab WHERE t.a > 2)) WHERE explain LIKE '% Output: %';
SELECT t.a, t.b FROM (SELECT * FROM tab WHERE t.a > 2) ORDER BY ALL;
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.b AS y FROM (SELECT * FROM tab ORDER BY t.a DESC LIMIT 2)) WHERE explain LIKE '% Output: %';
SELECT t.a, t.b FROM (SELECT * FROM tab ORDER BY t.a DESC LIMIT 2);
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT getSubcolumn(t, 'a') AS x, `t.a` AS y FROM (SELECT t, t.a FROM tab)) WHERE explain LIKE '% Output: %';
SELECT getSubcolumn(t, 'a'), `t.a` FROM (SELECT t, t.a FROM tab) ORDER BY ALL;
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT getSubcolumn(tt, 'x') AS p, getSubcolumn(`tt.x`, 'a') AS q FROM (SELECT tt, tt.x FROM tab_nested)) WHERE explain LIKE '% Output: %';
SELECT getSubcolumn(tt, 'x') AS p, getSubcolumn(`tt.x`, 'a') AS q FROM (SELECT tt, tt.x FROM tab_nested) ORDER BY ALL;

SELECT 'PREWHERE reads the subcolumn and does not return it';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.a AS x FROM (SELECT * FROM tab PREWHERE t.a > 2)) WHERE explain LIKE '% Output: %';
SELECT t.a FROM (SELECT * FROM tab PREWHERE t.a > 2) ORDER BY ALL;

SELECT 'another column with the name of the subcolumn';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT getSubcolumn(t, 'a') AS x, `t.a` AS y FROM (SELECT t, t.b AS `t.a` FROM tab)) WHERE explain LIKE '% Output: %';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT getSubcolumn(t, 'a') AS x, `t.a` AS y FROM (SELECT t, id + 10 AS `t.a` FROM tab WHERE t.a < 3)) WHERE explain LIKE '% Output: %';
SELECT getSubcolumn(t, 'a'), `t.a` FROM (SELECT t, t.b AS `t.a` FROM tab) ORDER BY ALL;
SELECT getSubcolumn(t, 'a'), `t.a` FROM (SELECT t, id + 10 AS `t.a` FROM tab WHERE t.a < 3) ORDER BY ALL;

SELECT 'a storage column or another subcolumn has the name of the subcolumn';
CREATE TABLE tab_shadow (m Map(String, UInt64), `m.key_a` UInt64, t Tuple(`a.size` UInt64, a String)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tab_shadow VALUES ({'a': 1}, 99, (99, 'hello'));
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT getSubcolumn(m, 'key_a') FROM (SELECT m FROM tab_shadow)) WHERE explain LIKE '% Output: %';
SELECT getSubcolumn(m, 'key_a') FROM (SELECT m FROM tab_shadow);
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT getSubcolumn(x, 'size') FROM (SELECT t.a AS x FROM tab_shadow)) WHERE explain LIKE '% Output: %';
SELECT getSubcolumn(x, 'size') FROM (SELECT t.a AS x FROM tab_shadow);

SELECT 'two columns are read as the same subcolumn';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT getSubcolumn(tt, 'x.a'), getSubcolumn(tt.x, 'a') FROM tab_nested) WHERE explain LIKE '% Output: %';
SELECT getSubcolumn(tt, 'x.a'), getSubcolumn(tt.x, 'a') FROM tab_nested ORDER BY ALL;

SELECT 'the filter reads the whole column';
CREATE TABLE tab_nullable (id UInt64, x Nullable(UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO tab_nullable VALUES (1, 1), (2, NULL), (3, 0);
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT x.null FROM (SELECT x FROM tab_nullable WHERE x)) WHERE explain LIKE '% Output: %';
SELECT x.null FROM (SELECT x FROM tab_nullable WHERE x);

SELECT 'the root of the plan is a sink';
SELECT sum(id) FROM tab SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1;
SELECT sum(t.a) FROM (SELECT * FROM tab) SETTINGS make_distributed_plan = 1, distributed_plan_execute_locally = 1;

SELECT 'final';
CREATE TABLE tab_replacing (id UInt64, t Tuple(a UInt64, b String)) ENGINE = ReplacingMergeTree ORDER BY id;
CREATE TABLE tab_summing (id UInt64, t Tuple(a UInt64, b String)) ENGINE = SummingMergeTree ORDER BY id;
INSERT INTO tab_replacing VALUES (1, (1, 'x')), (1, (2, 'y'));
INSERT INTO tab_summing VALUES (1, (1, 'x')), (1, (2, 'y'));
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.a FROM (SELECT * FROM tab_replacing FINAL)) WHERE explain LIKE '% Output: %';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.a FROM (SELECT * FROM tab_summing FINAL)) WHERE explain LIKE '% Output: %';
SELECT t.a FROM (SELECT * FROM tab_replacing FINAL);
SELECT t.a FROM (SELECT * FROM tab_summing FINAL);

SELECT 'a mutation applied on the fly';
CREATE TABLE tab_mutated (id UInt64, t Tuple(a UInt64, b String)) ENGINE = MergeTree ORDER BY id;
SYSTEM STOP MERGES tab_mutated;
INSERT INTO tab_mutated SELECT number, (number, toString(number)) FROM numbers(3);
ALTER TABLE tab_mutated UPDATE t = (id + 1000, 'updated') WHERE id = 1 SETTINGS mutations_sync = 0;
SELECT t.a, t.b FROM (SELECT * FROM tab_mutated) ORDER BY ALL SETTINGS apply_mutations_on_fly = 1;

SELECT 'disabled';
SELECT arraySort(splitByString(', ', substring(trimLeft(explain), 9))) FROM (EXPLAIN actions = 1 SELECT t.a FROM (SELECT * FROM tab)) WHERE explain LIKE '% Output: %' SETTINGS query_plan_remove_unused_subcolumns = 0;

DROP VIEW v;
DROP TABLE tab;
DROP TABLE tab_replacing;
DROP TABLE tab_summing;
DROP TABLE tab_mutated;
DROP TABLE tab_nested;
DROP TABLE tab_nullable;
DROP TABLE tab_shadow;
