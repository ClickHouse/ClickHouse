-- a real projection added later under the name of a hypothetical one makes EXPLAIN WHATIF fail with the error of ADD PROJECTION

SET enable_parallel_replicas = 0, optimize_use_projections = 1;
-- Pin prefer_optimize_projection: when the randomizer turns it on, EXPLAIN WHATIF serves the query from the
-- real projection and reports that instead of the "name already exists" status the test checks.
SET prefer_optimize_projection = 0;

DROP TABLE IF EXISTS t_name;
CREATE TABLE t_name (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_name SELECT number, number % 5 FROM numbers(1000);

CREATE HYPOTHETICAL PROJECTION p ON t_name (SELECT a, b ORDER BY b);
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_name WHERE b = 1) WHERE explain LIKE '  status:%';

ALTER TABLE t_name ADD PROJECTION p (SELECT a, b ORDER BY a);
ALTER TABLE t_name MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_name WHERE b = 1) WHERE explain LIKE '  status:%'; -- { serverError ILLEGAL_PROJECTION }

DROP TABLE t_name;
