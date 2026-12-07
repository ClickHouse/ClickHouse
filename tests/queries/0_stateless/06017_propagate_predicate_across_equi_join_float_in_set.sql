-- https://github.com/ClickHouse/ClickHouse/issues/137374

SET enable_join_runtime_filters = 0;
SET max_threads = 1;
CREATE TABLE fl (k Float64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE fr (k Float64) ENGINE = MergeTree ORDER BY k;
INSERT INTO fl VALUES (nan);
INSERT INTO fr VALUES (nan);
INSERT INTO fr
SELECT reinterpret(toUInt64(9221120237041090561), 'Float64');

SELECT count()
FROM (SELECT * FROM fl WHERE k IN (nan, 1.)) AS t
ALL INNER JOIN fr AS q ON t.k = q.k
SETTINGS join_algorithm = 'full_sorting_merge',
         query_plan_propagate_predicate_across_join = 1;

SELECT count()
FROM (SELECT * FROM fl WHERE k IN (nan, 1.)) AS t
ALL INNER JOIN fr AS q ON t.k = q.k
SETTINGS join_algorithm = 'full_sorting_merge',
         query_plan_propagate_predicate_across_join = 0;
