-- `system.query_views_log` has the UUID of a dependent materialized view.
--
-- The insert pipeline took it from the id that the view dependency graph has for the view. The graph knows
-- the view by name, so the UUID in the log was zero, and it was the UUID of the view only after an `ALTER`
-- of the view, which added the view to the graph with its UUID.

DROP TABLE IF EXISTS mv;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS src;

CREATE TABLE src (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE dst (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE MATERIALIZED VIEW mv TO dst AS SELECT k FROM src;

SET log_queries = 1;
SET log_query_views = 1;
SET log_queries_min_type = 'QUERY_FINISH';

INSERT INTO src VALUES (1);
ALTER TABLE mv MODIFY COMMENT 'it changes nothing in the query of the view';
INSERT INTO src VALUES (2);

SYSTEM FLUSH LOGS query_views_log;

SELECT
    count() AS inserts,
    countIf(view_uuid = (SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'mv')) AS with_uuid_of_view
FROM system.query_views_log
WHERE view_name = currentDatabase() || '.mv' AND event_date >= yesterday();

DROP TABLE mv;
DROP TABLE dst;
DROP TABLE src;
