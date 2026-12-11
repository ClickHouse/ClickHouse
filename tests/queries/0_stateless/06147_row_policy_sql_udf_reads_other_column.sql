-- A row policy is applied as a standalone expression to a table read through `Merge`.
-- Its SQL UDF reads a column that is not an argument of the UDF.
-- https://github.com/ClickHouse/ClickHouse/pull/140300#discussion_r4891374837

DROP ROW POLICY IF EXISTS p_06147 ON a_06147;
DROP FUNCTION IF EXISTS policy_udf_06147;
DROP TABLE IF EXISTS m_06147;
DROP TABLE IF EXISTS a_06147;

CREATE TABLE a_06147 (x UInt64, y UInt64) ENGINE = Memory;
INSERT INTO a_06147 VALUES (1, 0), (1, 1), (1, 2);
CREATE TABLE m_06147 AS a_06147 ENGINE = Merge(currentDatabase(), '^a_06147$');
CREATE FUNCTION policy_udf_06147 AS u -> u + y;
CREATE ROW POLICY p_06147 ON a_06147 USING policy_udf_06147(x) > 1 TO ALL;

SELECT x, y FROM a_06147 ORDER BY x, y;
SELECT x, y FROM m_06147 ORDER BY x, y;

DROP ROW POLICY p_06147 ON a_06147;
DROP FUNCTION policy_udf_06147;
DROP TABLE m_06147;
DROP TABLE a_06147;
