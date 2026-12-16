-- Random settings limits: optimize_use_projections=(1, None)

-- only the second part has the projection, so the optimizer reads it from p_b and the first part from the base table:
-- EXPLAIN WHATIF reports the baseline of both reads, and it does not estimate a candidate for such a read

DROP TABLE IF EXISTS t2;
CREATE TABLE t2 (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 100, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
SYSTEM STOP MERGES t2;
INSERT INTO t2 SELECT number, number % 100, number FROM numbers(10000);
ALTER TABLE t2 ADD PROJECTION p_b (SELECT * ORDER BY b);
INSERT INTO t2 SELECT number, number % 100, number FROM numbers(10000, 10000);

CREATE HYPOTHETICAL INDEX i ON t2 (c) TYPE minmax GRANULARITY 1;
EXPLAIN WHATIF SELECT * FROM t2 WHERE b = 42;
DROP HYPOTHETICAL INDEX i ON t2;

CREATE HYPOTHETICAL PROJECTION p_c ON t2 (SELECT * ORDER BY c);
EXPLAIN WHATIF SELECT * FROM t2 WHERE b = 42;

-- two reads of the table still fail: one read from p_b and one from the base table, and two reads of the base table
EXPLAIN WHATIF SELECT * FROM t2 WHERE b = 42 AND a >= 10000 UNION ALL SELECT * FROM t2 WHERE a < 100; -- { serverError NOT_IMPLEMENTED }
EXPLAIN WHATIF SELECT * FROM t2 AS x JOIN t2 AS y ON x.a = y.a WHERE x.a < 100; -- { serverError NOT_IMPLEMENTED }

DROP TABLE t2;
