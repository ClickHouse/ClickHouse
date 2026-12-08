-- A row policy that uses a column with a `DEFAULT` expression cannot be pushed into the read from `Memory`,
-- so it is applied by a filter step above the read. Neither the `PREWHERE` of the query nor the conditions
-- moved to `PREWHERE` by the optimizer may be evaluated on the rows the policy excludes.

SET optimize_move_to_prewhere = 1, query_plan_merge_filters = 1;

DROP TABLE IF EXISTS merge_over_leaf;
DROP TABLE IF EXISTS leaf;

CREATE TABLE leaf (a UInt64, visible UInt8 DEFAULT 1) ENGINE = Memory;
INSERT INTO leaf SELECT number, number < 5 FROM numbers(10);
CREATE TABLE merge_over_leaf (a UInt64, visible UInt8 DEFAULT 1) ENGINE = Merge(currentDatabase(), '^leaf$');

DROP ROW POLICY IF EXISTS p ON leaf;
CREATE ROW POLICY p ON leaf USING visible TO ALL;

SELECT 'Memory';
SELECT count() FROM leaf;
SELECT count() FROM leaf WHERE throwIf(a = 9, 'hidden row') = 0;
SELECT count() FROM leaf PREWHERE throwIf(a = 9, 'hidden row') = 0;
SELECT count() FROM leaf PREWHERE throwIf(a = 9, 'hidden row') = 0 WHERE throwIf(a = 8, 'hidden row') = 0;
SELECT a, visible FROM leaf PREWHERE a > 2 ORDER BY a;
SELECT a FROM leaf PREWHERE a > 1 WHERE a < 4 ORDER BY a;

-- A condition that reveals nothing about the rows the policy excludes is still evaluated in PREWHERE.
SELECT 'Memory PREWHERE placement';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM leaf WHERE a < 100 AND throwIf(a = 9, 'hidden row') = 0) WHERE explain LIKE '%Prewhere filter column: %a < 100%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM leaf PREWHERE a < 100) WHERE explain LIKE '%Prewhere filter column: %a < 100%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM leaf WHERE throwIf(a = 9, 'hidden row') = 0) WHERE explain LIKE '%Prewhere filter column%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT count() FROM leaf PREWHERE throwIf(a = 9, 'hidden row') = 0) WHERE explain LIKE '%Prewhere filter column%';

SELECT 'Merge';
SELECT count() FROM merge_over_leaf;
SELECT count() FROM merge_over_leaf WHERE throwIf(a = 9, 'hidden row') = 0;
SELECT count() FROM merge_over_leaf PREWHERE throwIf(a = 9, 'hidden row') = 0;
SELECT a, visible FROM merge_over_leaf PREWHERE a > 2 ORDER BY a;
SELECT a FROM merge_over_leaf PREWHERE a > 1 WHERE a < 4 ORDER BY a;

DROP ROW POLICY p ON leaf;
DROP TABLE merge_over_leaf;
DROP TABLE leaf;
