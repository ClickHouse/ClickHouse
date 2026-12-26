-- Tags: no-parallel
-- The counters in `system.events` are server-wide.
SET vector_query_plan_cache = 0;
SET mutations_sync = 1;
SET async_insert = 0;
DROP TABLE IF EXISTS vpc_counter_data;
DROP TABLE IF EXISTS vpc_counter_start;
CREATE TABLE vpc_counter_data (id UInt32, v UInt32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE vpc_counter_start (event String, value UInt64) ENGINE = Memory;

INSERT INTO vpc_counter_start
SELECT event, value FROM system.events
WHERE startsWith(event, 'VectorQueryPlanCacheDataVersionAdvance');

-- Each category must advance even though this writer has disabled plan caching.
INSERT INTO vpc_counter_data VALUES (1, 10);
INSERT INTO vpc_counter_data VALUES (2, 20);
OPTIMIZE TABLE vpc_counter_data FINAL SETTINGS optimize_skip_merged_partitions = 0;
ALTER TABLE vpc_counter_data UPDATE v = v + 1 WHERE id = 1;
SELECT sum(v) FROM vpc_counter_data;
ALTER TABLE vpc_counter_data ADD COLUMN note String;
TRUNCATE TABLE vpc_counter_data;

SELECT e.event, e.value > ifNull(b.value, 0)
FROM system.events AS e LEFT JOIN vpc_counter_start AS b ON e.event = b.event
WHERE startsWith(e.event, 'VectorQueryPlanCacheDataVersionAdvance')
ORDER BY e.event;

DROP TABLE vpc_counter_data;
DROP TABLE vpc_counter_start;
