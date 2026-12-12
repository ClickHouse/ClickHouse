-- Tags: no-random-detach
-- Tag no-random-detach: the subquery that finds the initial query by `log_comment` with `LIMIT 1` gets the `query_id`
--   of an internal `ATTACH TABLE`, which `system.query_log` has with the same `log_comment`, so the outer filter
--   finds no row

CREATE TABLE test
(
    `i1` Int64,
    `i2` Int64,
    `i3` Int64,
    `i4` Int64,
    `i5` Int64,
    `i6` Int64,
    `i7` Int64,
    `i8` Int64,
    `i9` Int64,
    `i10` Int64
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 8192;

CREATE VIEW test_view
AS SELECT *
FROM test;

SET prefer_localhost_replica = 0;
SET serialize_query_plan = 0;

SELECT max(i1)
FROM remote('localhost', currentDatabase(), test_view)
SETTINGS log_comment = 'THIS IS A COMMENT TO MARK THE INITIAL QUERY';

SYSTEM FLUSH LOGS query_log;

SELECT columns
FROM system.query_log
WHERE event_date >= yesterday() AND event_time >= now() - 600 AND
    initial_query_id = (
        SELECT query_id
        FROM system.query_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600
            AND current_database = currentDatabase()
            AND log_comment = 'THIS IS A COMMENT TO MARK THE INITIAL QUERY'
        LIMIT 1)
    AND type = 'QueryFinish'
    AND NOT is_initial_query;
