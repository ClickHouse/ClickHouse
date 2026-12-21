-- the rows of a limit with ties are estimated with the distinct count of its key

SET explain_query_plan_default = 'legacy', use_statistics = 1, materialize_statistics_on_insert = 1;
SET query_plan_join_swap_table = 'auto', query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0;
SET use_hash_table_stats_for_join_reordering = 0, enable_join_runtime_filters = 0, query_plan_top_k_through_join = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, query_plan_optimize_lazy_materialization = 0;

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;
DROP TABLE IF EXISTS lb;
DROP TABLE IF EXISTS rb;

CREATE TABLE l (id UInt64, same UInt8, uniq UInt64) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic, uniq_v2';
CREATE TABLE r (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic, uniq_v2';
INSERT INTO l SELECT number, 0, number FROM numbers(100000);
INSERT INTO r SELECT number FROM numbers(10000);

-- all rows tie, so the limit keeps the whole table and the smaller r is the build side
SELECT arrayStringConcat(groupArray(extract(explain, 'ReadFromMergeTree \\(\\w+\\.(\\w+)\\)')), ', ') FROM (EXPLAIN
    SELECT l.id, r.id FROM (SELECT * FROM l ORDER BY same LIMIT 10 WITH TIES) AS l LEFT JOIN r ON r.id = l.id)
WHERE explain LIKE '%ReadFromMergeTree%';

-- a unique key: about ten rows, the build side
SELECT arrayStringConcat(groupArray(extract(explain, 'ReadFromMergeTree \\(\\w+\\.(\\w+)\\)')), ', ') FROM (EXPLAIN
    SELECT l.id, r.id FROM (SELECT * FROM l ORDER BY uniq LIMIT 10 WITH TIES) AS l LEFT JOIN r ON r.id = l.id)
WHERE explain LIKE '%ReadFromMergeTree%';

-- no rows and the last ten rows: the ties cannot add rows that the limit or the offset drops
SELECT arrayStringConcat(groupArray(extract(explain, 'ReadFromMergeTree \\(\\w+\\.(\\w+)\\)')), ', ') FROM (EXPLAIN
    SELECT l.id, r.id FROM (SELECT * FROM l ORDER BY same LIMIT 0 WITH TIES) AS l LEFT JOIN r ON r.id = l.id)
WHERE explain LIKE '%ReadFromMergeTree%';
SELECT arrayStringConcat(groupArray(extract(explain, 'ReadFromMergeTree \\(\\w+\\.(\\w+)\\)')), ', ') FROM (EXPLAIN
    SELECT l.id, r.id FROM (SELECT * FROM l ORDER BY same LIMIT 10 OFFSET 99990 WITH TIES) AS l LEFT JOIN r ON r.id = l.id)
WHERE explain LIKE '%ReadFromMergeTree%';

-- only basic statistics: the distinct count is a guess, so the estimate stays at the limit and the limited side builds
CREATE TABLE lb (id UInt64, same UInt8) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic';
CREATE TABLE rb (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic';
INSERT INTO lb SELECT number, 0 FROM numbers(100000);
INSERT INTO rb SELECT number FROM numbers(11);
SELECT arrayStringConcat(groupArray(extract(explain, 'ReadFromMergeTree \\(\\w+\\.(\\w+)\\)')), ', ') FROM (EXPLAIN
    SELECT l.id, r.id FROM (SELECT * FROM lb ORDER BY same LIMIT 10 WITH TIES) AS l LEFT JOIN rb AS r ON r.id = l.id)
WHERE explain LIKE '%ReadFromMergeTree%';

DROP TABLE l;
DROP TABLE r;
DROP TABLE lb;
DROP TABLE rb;
