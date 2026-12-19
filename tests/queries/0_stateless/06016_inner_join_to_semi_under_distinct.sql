SET enable_analyzer = 1;
SET query_plan_join_swap_table = 'false';
SET join_algorithm = 'hash';
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS fact;
DROP TABLE IF EXISTS dim;

CREATE TABLE fact (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE dim (k UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO fact SELECT number % 100, number FROM numbers(10000);
INSERT INTO dim SELECT number % 50, number % 7 FROM numbers(200);

SELECT 'distinct over the right side';
SELECT trim(extract(explain, 'Type: \\w+ \\| Strictness: \\w+')) FROM (EXPLAIN actions = 1 SELECT DISTINCT dim.b FROM fact JOIN dim ON fact.k = dim.k) WHERE explain LIKE '%Strictness%';
SELECT DISTINCT dim.b FROM fact JOIN dim ON fact.k = dim.k ORDER BY dim.b;

SELECT 'group by the left side with min and uniqExact';
SELECT trim(extract(explain, 'Type: \\w+ \\| Strictness: \\w+')) FROM (EXPLAIN actions = 1 SELECT fact.k % 3 AS g, min(fact.v), uniqExact(fact.v) FROM fact JOIN dim ON fact.k = dim.k GROUP BY g) WHERE explain LIKE '%Strictness%';
SELECT fact.k % 3 AS g, min(fact.v), max(fact.v), uniqExact(fact.v), sumDistinct(fact.v) FROM fact JOIN dim ON fact.k = dim.k GROUP BY g ORDER BY g;
SELECT fact.k % 3 AS g, min(fact.v), max(fact.v), uniqExact(fact.v), sumDistinct(fact.v) FROM fact JOIN dim ON fact.k = dim.k GROUP BY g ORDER BY g
SETTINGS query_plan_convert_inner_join_to_semi_under_distinct = 0;

SELECT 'count depends on duplicates';
SELECT trim(extract(explain, 'Type: \\w+ \\| Strictness: \\w+')) FROM (EXPLAIN actions = 1 SELECT dim.b, count() FROM fact JOIN dim ON fact.k = dim.k GROUP BY dim.b) WHERE explain LIKE '%Strictness%';

SELECT 'both sides are read';
SELECT trim(extract(explain, 'Type: \\w+ \\| Strictness: \\w+')) FROM (EXPLAIN actions = 1 SELECT DISTINCT dim.b, fact.v FROM fact JOIN dim ON fact.k = dim.k) WHERE explain LIKE '%Strictness%';

SELECT 'limit between the join and distinct';
SELECT trim(extract(explain, 'Type: \\w+ \\| Strictness: \\w+')) FROM (EXPLAIN actions = 1 SELECT DISTINCT b FROM (SELECT dim.b FROM fact JOIN dim ON fact.k = dim.k LIMIT 10)) WHERE explain LIKE '%Strictness%';

SELECT 'non-equi condition';
SELECT trim(extract(explain, 'Type: \\w+ \\| Strictness: \\w+')) FROM (EXPLAIN actions = 1 SELECT DISTINCT dim.b FROM fact JOIN dim ON fact.k = dim.k AND fact.v > dim.b) WHERE explain LIKE '%Strictness%';

SELECT 'setting disabled';
SELECT trim(extract(explain, 'Type: \\w+ \\| Strictness: \\w+')) FROM (EXPLAIN actions = 1 SELECT DISTINCT dim.b FROM fact JOIN dim ON fact.k = dim.k SETTINGS query_plan_convert_inner_join_to_semi_under_distinct = 0) WHERE explain LIKE '%Strictness%';

DROP TABLE fact;
DROP TABLE dim;
