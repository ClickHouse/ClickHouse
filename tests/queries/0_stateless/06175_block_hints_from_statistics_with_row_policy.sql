-- A row policy that filters by a column itself: the header of the reading has had two columns of this name, and the
-- name does not find the one that is left. The bounds from the statistics of a data part (see
-- `use_statistics_for_block_hints`) are not attached to such a column, and the query works as without them.

SET use_statistics_for_block_hints = 1;

DROP TABLE IF EXISTS t_hints_policy;
CREATE TABLE t_hints_policy (a UInt8, b UInt8) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_hints_policy VALUES (0, 10), (5, 20), (7, 30), (7, 40);

DROP ROW POLICY IF EXISTS p_hints_policy ON t_hints_policy;
CREATE ROW POLICY p_hints_policy ON t_hints_policy USING a TO ALL;

SELECT 1, a, sum(b) FROM t_hints_policy GROUP BY a ORDER BY a;
SELECT 2, a, b, count() FROM t_hints_policy GROUP BY a, b ORDER BY a, b;
SELECT 3, b, count() FROM t_hints_policy GROUP BY b ORDER BY b;
SELECT 4, a, sum(b) FROM t_hints_policy PREWHERE b > 20 GROUP BY a ORDER BY a;

DROP ROW POLICY p_hints_policy ON t_hints_policy;
DROP TABLE t_hints_policy;
