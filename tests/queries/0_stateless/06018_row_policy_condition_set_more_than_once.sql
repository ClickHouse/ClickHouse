-- A query can set the condition of a row policy more than once. The last one is in effect, and every one
-- of them is a part of the query: it is formatted, in the order of the query, and its secrets are hidden in the logs.
-- The conditions with the same text used to be formatted as one, so the query that was formatted
-- (it is what an `ON CLUSTER` query sends to the hosts) could set another condition than the query itself.

CREATE TABLE t (a UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t SELECT number FROM numbers(10);

SELECT formatQuerySingleLine('CREATE ROW POLICY p ON t USING a < 1, USING a < 2, USING a < 1');
SELECT formatQuerySingleLine('CREATE ROW POLICY p ON t USING a < 1, USING a < 1');
SELECT formatQuerySingleLine('ALTER ROW POLICY p ON t USING a < 1, USING NONE');

CREATE ROW POLICY p_06018 ON t USING a < 1, USING a < 2, USING a < 1 TO ALL;
SELECT select_filter FROM system.row_policies WHERE short_name = 'p_06018' AND database = currentDatabase();
SELECT count() FROM t;

ALTER ROW POLICY p_06018 ON t USING a < 3, USING a < 3;
SELECT count() FROM t;

ALTER ROW POLICY p_06018 ON t USING a < 3, USING NONE;
SELECT count() FROM t;

-- The condition that is replaced has a secret: the password of `remote`.
ALTER ROW POLICY p_06018 ON t USING a IN (SELECT dummy FROM remote('127.0.0.1', 'system', 'one', 'default', 'secret_06018')), USING a < 5;
SELECT count() FROM t;

SYSTEM FLUSH LOGS query_log;
SELECT DISTINCT position(query, '[HIDDEN]') > 0, position(query, 'secret_06018') > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND query LIKE 'ALTER ROW POLICY p\\_06018 ON t %remote%';

DROP ROW POLICY p_06018 ON t;
DROP TABLE t;
