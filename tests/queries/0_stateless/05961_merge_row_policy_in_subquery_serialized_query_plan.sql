-- A row policy on a `Merge` table with an `IN` subquery applies to a read shipped as a serialized query plan.
-- The read of a `Merge` table is rebuilt on the remote replica, and the plan of the subquery used to throw
-- `NOT_FOUND_COLUMN_IN_BLOCK`.

DROP TABLE IF EXISTS m_05961;
DROP TABLE IF EXISTS leaf_05961_1;
DROP TABLE IF EXISTS leaf_05961_2;

CREATE TABLE leaf_05961_1 (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE leaf_05961_2 (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO leaf_05961_1 SELECT number FROM numbers(10);
INSERT INTO leaf_05961_2 SELECT number + 10 FROM numbers(10);
CREATE TABLE m_05961 AS leaf_05961_1 ENGINE = Merge(currentDatabase(), '^leaf_05961_');

DROP ROW POLICY IF EXISTS rp_05961 ON m_05961;
CREATE ROW POLICY rp_05961 ON m_05961 FOR SELECT USING x IN (SELECT number * 3 FROM numbers(7)) TO CURRENT_USER;

SELECT 'local', groupArray(x) FROM (SELECT x FROM m_05961 ORDER BY x);
SELECT 'sql', groupArray(x) FROM (SELECT x FROM remote('127.0.0.2', currentDatabase(), m_05961) ORDER BY x)
    SETTINGS serialize_query_plan = 0, prefer_localhost_replica = 0;
SELECT 'plan', groupArray(x) FROM (SELECT x FROM remote('127.0.0.2', currentDatabase(), m_05961) ORDER BY x)
    SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;

ALTER ROW POLICY rp_05961 ON m_05961 USING x NOT IN (SELECT number FROM numbers(18)) OR x = 1;
SELECT 'not in', groupArray(x) FROM (SELECT x FROM remote('127.0.0.2', currentDatabase(), m_05961) ORDER BY x)
    SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;

ALTER ROW POLICY rp_05961 ON m_05961 USING x IN (SELECT number FROM (SELECT number FROM numbers(20)) WHERE number % 5 = 0);
SELECT 'from subquery', groupArray(x) FROM (SELECT x FROM remote('127.0.0.2', currentDatabase(), m_05961) ORDER BY x)
    SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0;

DROP ROW POLICY rp_05961 ON m_05961;
DROP TABLE m_05961;
DROP TABLE leaf_05961_1;
DROP TABLE leaf_05961_2;
