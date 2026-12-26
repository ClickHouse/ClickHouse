-- https://github.com/ClickHouse/ClickHouse/issues/143462
-- A chain comparing an `Array` or a `Tuple` column with strings is not rewritten to `IN`, whose set would take
-- the strings for one value of the column's type.

SET enable_analyzer = 1;
SET optimize_min_equality_disjunction_chain_length = 3, optimize_min_inequality_conjunction_chain_length = 3;

DROP TABLE IF EXISTS t_06340;
CREATE TABLE t_06340 (a Array(UInt8), b Tuple(UInt8, UInt8)) ENGINE = Memory;
INSERT INTO t_06340 VALUES ([1], (1, 2));

SELECT count() FROM t_06340 WHERE a = '[1]' OR a = '[2]' OR a = '[3]';
SELECT count() FROM t_06340 WHERE a != '[1]' AND a != '[2]' AND a != '[3]';
SELECT count() FROM t_06340 WHERE b = '(1,2)' OR b = '(2,3)' OR b = '(3,4)';
SELECT count() FROM t_06340 WHERE b != '(1,2)' AND b != '(2,3)' AND b != '(3,4)';

DROP TABLE t_06340;
