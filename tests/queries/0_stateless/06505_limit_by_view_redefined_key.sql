-- Tags: no-parallel-replicas
DROP VIEW IF EXISTS limit_by_pages;
DROP TABLE IF EXISTS limit_by_visits;
CREATE TABLE limit_by_visits (ts UInt64, host String, path String) ENGINE = MergeTree ORDER BY ts;
INSERT INTO limit_by_visits SELECT number, concat('h', toString(intDiv(number, 20) % 50)), concat('/p', toString(number % 20))
FROM numbers(1000000);
CREATE VIEW limit_by_pages AS
SELECT ts, host || path AS path FROM limit_by_visits ORDER BY limit_by_visits.path, ts;

-- Each raw path corresponds to 50 distinct computed keys.
SET merge_tree_min_rows_for_concurrent_read = 8192, merge_tree_min_bytes_for_concurrent_read = 0, max_threads = 4, query_plan_push_limit_by_into_sort = 1;
SELECT count() FROM (SELECT ts, path FROM limit_by_pages LIMIT 1 BY path);
SELECT count() FROM (SELECT ts, path FROM limit_by_pages LIMIT 1 BY path) SETTINGS query_plan_push_limit_by_into_sort = 0;

DROP VIEW limit_by_pages;
DROP TABLE limit_by_visits;
