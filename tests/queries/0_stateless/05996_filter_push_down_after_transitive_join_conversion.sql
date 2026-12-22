-- The transitive conversion converts an outer join to INNER after the filter push-down has run. The filter push-down
-- runs again then, so that the filter above the converted join is pushed below it, as for an INNER JOIN. The plan has
-- the same steps, and the indexes of the joined table are used.

SET enable_analyzer = 1;
SET join_use_nulls = 1;
SET query_plan_filter_push_down = 1;
SET query_plan_convert_outer_join_to_inner_join = 1;
SET query_plan_convert_outer_join_to_inner_join_transitively = 1;
SET query_plan_optimize_join_order_randomize = 0;
-- The estimates differ between the queries compared below, which must not swap the sides of one of them only.
SET query_plan_join_swap_table = 0;
SET enable_join_runtime_filters = 0;
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;

-- `Memory`, so that `force_primary_key` concerns only the other table.
CREATE TABLE l (k UInt64) ENGINE = Memory;
CREATE TABLE r (k UInt64, s String) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 1;

INSERT INTO l SELECT number FROM numbers(10);
INSERT INTO r SELECT number, toString(number) FROM numbers(10);

-- `IN (subquery)` cannot be evaluated before its set is built, so the join is converted to INNER only by the transitive
-- conversion.
SELECT '-- filter with IN (subquery)';
SELECT
    (SELECT extractAll(explain, '"Node Type": "([^"]+)"') FROM (EXPLAIN json = 1 SELECT l.k, r.s FROM l INNER JOIN r ON l.k = r.k
        WHERE r.s IN (SELECT s FROM r WHERE s = '3')))
    = (SELECT extractAll(explain, '"Node Type": "([^"]+)"') FROM (EXPLAIN json = 1 SELECT l.k, r.s FROM l LEFT JOIN r ON l.k = r.k
        WHERE r.s IN (SELECT s FROM r WHERE s = '3')));
SELECT l.k, r.s FROM l LEFT JOIN r ON l.k = r.k WHERE r.s IN (SELECT s FROM r WHERE s = '3');

-- `r.s IS NULL` keeps the rows padded with NULLs, which the INNER JOIN above drops during the transitive conversion.
SELECT '-- join converted by the condition of an enclosing join';
SELECT
    (SELECT extractAll(explain, '"Node Type": "([^"]+)"') FROM (EXPLAIN json = 1
        SELECT count() FROM (SELECT r.k AS k FROM l INNER JOIN r ON l.k = r.k WHERE r.s = '3' OR r.s IS NULL GROUP BY r.k) AS sub
        INNER JOIN l AS l2 ON sub.k = l2.k))
    = (SELECT extractAll(explain, '"Node Type": "([^"]+)"') FROM (EXPLAIN json = 1
        SELECT count() FROM (SELECT r.k AS k FROM l LEFT JOIN r ON l.k = r.k WHERE r.s = '3' OR r.s IS NULL GROUP BY r.k) AS sub
        INNER JOIN l AS l2 ON sub.k = l2.k));
SELECT count() FROM (SELECT r.k AS k FROM l LEFT JOIN r ON l.k = r.k WHERE r.s = '3' OR r.s IS NULL GROUP BY r.k) AS sub
INNER JOIN l AS l2 ON sub.k = l2.k SETTINGS force_primary_key = 1;

-- A lookup of rows by their position, which uses the index only when the filter is pushed down to the table.
SELECT '-- _part_offset';
SELECT
    (SELECT groupArray(explain) FROM (EXPLAIN indexes = 1 SELECT l.k FROM l INNER JOIN r ON l.k = r.k
        WHERE r._part_starting_offset + r._part_offset IN (SELECT _part_starting_offset + _part_offset FROM r WHERE s = '3'))
        WHERE explain LIKE '%Condition:%' OR explain LIKE '%Granules: %/%')
    = (SELECT groupArray(explain) FROM (EXPLAIN indexes = 1 SELECT l.k FROM l LEFT JOIN r ON l.k = r.k
        WHERE r._part_starting_offset + r._part_offset IN (SELECT _part_starting_offset + _part_offset FROM r WHERE s = '3'))
        WHERE explain LIKE '%Condition:%' OR explain LIKE '%Granules: %/%');
SELECT l.k, r.s FROM l LEFT JOIN r ON l.k = r.k
WHERE r._part_starting_offset + r._part_offset IN (SELECT _part_starting_offset + _part_offset FROM r WHERE s = '3');

DROP TABLE l;
DROP TABLE r;
