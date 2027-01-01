-- Tags: no-flaky-check, no-parallel, memory-engine
-- no-parallel: Slows down query_log

DROP TABLE IF EXISTS slow_log;
DROP TABLE IF EXISTS expected_rows;

CREATE TABLE expected_rows (QUERY_GROUP_ID String, max_read_rows UInt64) Engine=Memory;
INSERT INTO expected_rows VALUES('main_dashboard_top_query', 500), ('main_dashboard_bottom_query', 500);

SET log_queries=1;
SELECT 1;
SYSTEM FLUSH LOGS query_log;

CREATE MATERIALIZED VIEW slow_log Engine=Memory AS
(
        SELECT * FROM
        (
            SELECT
                extract(query,'/\\*\\s*QUERY_GROUP_ID:(.*?)\\s*\\*/') as QUERY_GROUP_ID,
                *
            FROM system.query_log
            WHERE type<>1 and event_date >= yesterday() AND event_time >= now() - 600
        ) as ql
        INNER JOIN expected_rows USING (QUERY_GROUP_ID)
        WHERE read_rows > max_read_rows
);

SELECT 1 /* QUERY_GROUP_ID:main_dashboard_top_query */;
SELECT 1 /* QUERY_GROUP_ID:main_dashboard_bottom_query */;

SELECT sum(number) > 0 FROM numbers(1000) /* QUERY_GROUP_ID:main_dashboard_top_query */;
SELECT sum(number) > 0 FROM numbers(1000) /* QUERY_GROUP_ID:main_dashboard_bottom_query */;

SET log_queries=0;
SYSTEM FLUSH LOGS query_log;

SELECT '=== system.query_log ===';

SELECT
    extract(query,'/\\*\\s*QUERY_GROUP_ID:(.*?)\\s*\\*/') as QUERY_GROUP_ID,
    count()
FROM system.query_log
WHERE current_database = currentDatabase() AND type<>1 and event_date >= yesterday() AND event_time >= now() - 600 and QUERY_GROUP_ID<>''
GROUP BY QUERY_GROUP_ID
ORDER BY QUERY_GROUP_ID;

SELECT '=== slowlog ===';

SELECT
    QUERY_GROUP_ID,
    count()
FROM slow_log
WHERE current_database = currentDatabase()
GROUP BY QUERY_GROUP_ID
ORDER BY QUERY_GROUP_ID;

DROP TABLE slow_log;
DROP TABLE expected_rows;
