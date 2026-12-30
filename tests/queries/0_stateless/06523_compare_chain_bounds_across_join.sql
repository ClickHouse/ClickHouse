-- a bound in a filter of one join input, with a comparison that links the inputs, prunes the other input

-- the runner randomizes it
SET optimize_and_compare_chain = 1;

DROP TABLE IF EXISTS t_chain_l;
DROP TABLE IF EXISTS t_chain_r;
-- ReplacingMergeTree for the case with FINAL, the keys are unique
CREATE TABLE t_chain_l (k UInt64, a UInt64, b UInt64) ENGINE = ReplacingMergeTree ORDER BY a;
CREATE TABLE t_chain_r (k UInt64, x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_chain_l SELECT number % 10, number, number + 1 FROM numbers(1000);
INSERT INTO t_chain_r SELECT number % 10, number FROM numbers(1000);

-- a query throws unless both tables prune by their keys
SET force_primary_key = 1;

SELECT 'link in ON, bound in WHERE', count() FROM t_chain_l AS l JOIN t_chain_r AS r ON l.k = r.k AND l.a < r.x WHERE r.x < 50;
SELECT 'link in ON, bound in a subquery', count() FROM t_chain_l AS l JOIN (SELECT * FROM t_chain_r WHERE x < 50) AS r ON l.k = r.k AND l.a < r.x;
SELECT 'no equality in ON', count() FROM t_chain_l AS l JOIN (SELECT * FROM t_chain_r WHERE x < 50) AS r ON l.a < r.x;
SELECT 'bound of the left input', count() FROM (SELECT * FROM t_chain_l WHERE a >= 950) AS l JOIN t_chain_r AS r ON l.k = r.k AND r.x > l.a;
SELECT 'left join, right input', count() FROM (SELECT * FROM t_chain_l WHERE a >= 950) AS l LEFT JOIN t_chain_r AS r ON l.k = r.k AND r.x > l.a;
SELECT 'link in a filter of the other input', count() FROM (SELECT * FROM t_chain_l WHERE a < b) AS l JOIN (SELECT * FROM t_chain_r WHERE x < 50) AS r ON l.b = r.x;
SELECT 'two inequalities of one column', count() FROM t_chain_l AS l JOIN (SELECT * FROM t_chain_r WHERE x < 50) AS r ON l.a <= r.x AND r.x < l.b;

-- a left join keeps the left rows
SELECT count() FROM t_chain_l AS l LEFT JOIN (SELECT * FROM t_chain_r WHERE x < 50) AS r ON l.k = r.k AND l.a < r.x; -- { serverError INDEX_NOT_USED }
-- ANY chooses a row before the comparison runs
SELECT count() FROM t_chain_l AS l ANY JOIN (SELECT * FROM t_chain_r WHERE x < 50) AS r ON l.k = r.k AND l.a < r.x; -- { serverError INDEX_NOT_USED }
-- a lower bound of b does not bound a
SELECT count() FROM (SELECT * FROM t_chain_l WHERE a < b) AS l JOIN (SELECT * FROM t_chain_r WHERE x > 950) AS r ON l.b = r.x; -- { serverError INDEX_NOT_USED }
SELECT count() FROM t_chain_l AS l JOIN (SELECT * FROM t_chain_r WHERE x < 50) AS r ON l.k = r.k AND l.a < r.x SETTINGS optimize_and_compare_chain = 0; -- { serverError INDEX_NOT_USED }
-- a read with FINAL does not derive bounds
SELECT count() FROM t_chain_l AS l FINAL JOIN (SELECT * FROM t_chain_r WHERE x < 50) AS r ON l.k = r.k AND l.a < r.x; -- { serverError INDEX_NOT_USED }

DROP TABLE t_chain_l;
DROP TABLE t_chain_r;
