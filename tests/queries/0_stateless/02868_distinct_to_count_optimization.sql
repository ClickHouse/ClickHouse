-- Tags: no-parallel-replicas
-- no-parallel-replicas: the test reads the aggregate function from the plan

drop table if exists test_rewrite_uniq_to_count;

CREATE TABLE test_rewrite_uniq_to_count
(
    `a` UInt8,
    `b` UInt8,
    `c` UInt8
) ENGINE = MergeTree ORDER BY `a`;


INSERT INTO test_rewrite_uniq_to_count values ('1', '1', '1'), ('1', '1', '1');
INSERT INTO test_rewrite_uniq_to_count values ('2', '2', '2'), ('2', '2', '2');
INSERT INTO test_rewrite_uniq_to_count values ('3', '3', '3'), ('3', '3', '3');

set optimize_uniq_to_count=true;
set explain_query_plan_default='legacy';


SELECT '1. test simple distinct';
SELECT uniq(a) FROM (SELECT DISTINCT a FROM test_rewrite_uniq_to_count);
SELECT countIf(explain LIKE '%Function: count()%') FROM (EXPLAIN actions = 1 SELECT uniq(a) FROM (SELECT DISTINCT a FROM test_rewrite_uniq_to_count));


SELECT '2. test distinct with subquery alias';
SELECT uniq(t.a) FROM (SELECT DISTINCT a FROM test_rewrite_uniq_to_count) t;
SELECT countIf(explain LIKE '%Function: count()%') FROM (EXPLAIN actions = 1 SELECT uniq(t.a) FROM (SELECT DISTINCT a FROM test_rewrite_uniq_to_count) t);

SELECT '3. test distinct with compound column name';
SELECT uniq(a) FROM (SELECT DISTINCT test_rewrite_uniq_to_count.a FROM test_rewrite_uniq_to_count) t;
SELECT countIf(explain LIKE '%Function: count()%') FROM (EXPLAIN actions = 1 SELECT uniq(a) FROM (SELECT DISTINCT test_rewrite_uniq_to_count.a FROM test_rewrite_uniq_to_count) t);

SELECT '4. test distinct with select expression alias';
SELECT uniq(alias_of_a) FROM (SELECT DISTINCT a as alias_of_a FROM test_rewrite_uniq_to_count) t;
SELECT countIf(explain LIKE '%Function: count()%') FROM (EXPLAIN actions = 1 SELECT uniq(alias_of_a) FROM (SELECT DISTINCT a as alias_of_a FROM test_rewrite_uniq_to_count) t);


SELECT '5. test simple group by';
SELECT uniq(a) FROM (SELECT a, sum(b) FROM test_rewrite_uniq_to_count GROUP BY a);
SELECT countIf(explain LIKE '%Function: count()%') FROM (EXPLAIN actions = 1 SELECT uniq(a) FROM (SELECT a, sum(b) FROM test_rewrite_uniq_to_count GROUP BY a));

SELECT '6. test group by with subquery alias';
SELECT uniq(t.a) FROM (SELECT a, sum(b) FROM test_rewrite_uniq_to_count GROUP BY a) t;
SELECT countIf(explain LIKE '%Function: count()%') FROM (EXPLAIN actions = 1 SELECT uniq(t.a) FROM (SELECT a, sum(b) FROM test_rewrite_uniq_to_count GROUP BY a) t);

SELECT '7. test group by with compound column name';
SELECT uniq(t.alias_of_a) FROM (SELECT a as alias_of_a, sum(b) FROM test_rewrite_uniq_to_count GROUP BY a) t;
SELECT countIf(explain LIKE '%Function: count()%') FROM (EXPLAIN actions = 1 SELECT uniq(t.alias_of_a) FROM (SELECT a as alias_of_a, sum(b) FROM test_rewrite_uniq_to_count GROUP BY a) t);

SELECT '8. test group by with select expression alias';
SELECT uniq(t.alias_of_a) FROM (SELECT a as alias_of_a, sum(b) FROM test_rewrite_uniq_to_count GROUP BY alias_of_a) t;
SELECT countIf(explain LIKE '%Function: count()%') FROM (EXPLAIN actions = 1 SELECT uniq(t.alias_of_a) FROM (SELECT a as alias_of_a, sum(b) FROM test_rewrite_uniq_to_count GROUP BY alias_of_a) t);

drop table if exists test_rewrite_uniq_to_count;
