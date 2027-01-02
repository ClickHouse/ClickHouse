-- A plan of the query plan cache must keep the `trivial_limit` of a small `LIMIT`: without it,
-- `max_rows_to_read` counts the whole table before the `LIMIT` can stop the read.

DROP TABLE IF EXISTS t_qpc_trivial_limit;
CREATE TABLE t_qpc_trivial_limit (k UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
INSERT INTO t_qpc_trivial_limit SELECT number FROM numbers(1000000);

SET allow_experimental_query_plan_cache = 1, enable_query_plan_cache = 1;
SET max_threads = 1;

-- Without `ORDER BY` the rows returned by a `LIMIT` can come from any part of the table
-- (parallel replicas, randomized range splitting), so print only that they are table rows.

-- Cold execution under the limit.
SELECT k < 1000000 FROM t_qpc_trivial_limit LIMIT 3 SETTINGS max_rows_to_read = 10000;
SELECT k < 1000000 FROM t_qpc_trivial_limit LIMIT 3 SETTINGS max_rows_to_read = 10000;

-- A plan cached without the limit, then hit under it.
SELECT k < 1000000 FROM t_qpc_trivial_limit LIMIT 2;
SELECT k < 1000000 FROM t_qpc_trivial_limit LIMIT 2 SETTINGS max_rows_to_read = 10000;

-- The limit is still enforced when the `LIMIT` does not fit into it.
SELECT k FROM t_qpc_trivial_limit LIMIT 50000 SETTINGS max_rows_to_read = 10000 FORMAT Null; -- { serverError TOO_MANY_ROWS }

DROP TABLE t_qpc_trivial_limit;
