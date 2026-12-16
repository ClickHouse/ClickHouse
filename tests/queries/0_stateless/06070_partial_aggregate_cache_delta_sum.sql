-- `deltaSum` is correct only when its state receives the rows in order. The partial aggregate cache merges the
-- states of the parts in an order of its own, so it must not be used for such a function.

SET use_partial_aggregate_cache = 1;
SET optimize_aggregation_in_order = 0;
SET max_rows_to_group_by = 0;
SET group_by_overflow_mode = 'throw';
SET max_threads = 1;

DROP TABLE IF EXISTS t_pac_delta_sum;
CREATE TABLE t_pac_delta_sum (x UInt64) ENGINE = MergeTree ORDER BY x;
SYSTEM STOP MERGES t_pac_delta_sum;
INSERT INTO t_pac_delta_sum VALUES (0), (100);
INSERT INTO t_pac_delta_sum VALUES (200), (300);

SELECT deltaSum(x) FROM t_pac_delta_sum SETTINGS use_partial_aggregate_cache = 0;
SELECT deltaSum(x) FROM t_pac_delta_sum;
SELECT deltaSum(x) FROM t_pac_delta_sum;
SELECT x % 2 AS k, deltaSum(x) FROM t_pac_delta_sum GROUP BY k ORDER BY k;
SELECT x % 2 AS k, deltaSum(x) FROM t_pac_delta_sum GROUP BY k ORDER BY k;

-- The same for the states of `deltaSum` merged with -Merge.
DROP TABLE IF EXISTS t_pac_delta_sum_states;
CREATE TABLE t_pac_delta_sum_states (s AggregateFunction(deltaSum, UInt64)) ENGINE = MergeTree ORDER BY tuple();
SYSTEM STOP MERGES t_pac_delta_sum_states;
INSERT INTO t_pac_delta_sum_states SELECT deltaSumState(x) FROM values('x UInt64', 0, 100);
INSERT INTO t_pac_delta_sum_states SELECT deltaSumState(x) FROM values('x UInt64', 200, 300);
SELECT deltaSumMerge(s) FROM t_pac_delta_sum_states SETTINGS use_partial_aggregate_cache = 0;
SELECT deltaSumMerge(s) FROM t_pac_delta_sum_states;
SELECT deltaSumMerge(s) FROM t_pac_delta_sum_states;

DROP TABLE t_pac_delta_sum;
DROP TABLE t_pac_delta_sum_states;
