-- Tags: no-parallel
-- Tag no-parallel: the test counts loads of statistics from disk, and a concurrent `CREATE TABLE ... UUID` clears the server-wide statistics cache.

-- Every load of the column statistics of a data part from disk is reported by the profile events
-- `LoadedPartStatistics` (number of loads) and `LoadedPartStatisticsMicroseconds`, whatever needs
-- the statistics: part pruning by statistics, answering `min`, `max` and `count` from statistics,
-- the ordering of `PREWHERE` conditions or the ordering of joins.

SET enable_analyzer = 1;
SET enable_parallel_replicas = 0;
SET async_insert = 0;
SET materialize_statistics_on_insert = 1, materialize_statistics_on_insert_max_table_size = 0;
SET use_query_cache = 0, use_query_condition_cache = 0;
-- Everything the answering of `min` and `max` from statistics depends on.
SET optimize_use_projections = 1, optimize_use_implicit_projections = 1;
SET optimize_aggregation_in_order = 0, force_aggregation_in_order = 0;
SET aggregate_functions_null_for_empty = 0;
-- Everything the ordering of `PREWHERE` conditions and of joins by statistics depends on.
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SET query_plan_optimize_join_order_limit = 10;
-- The parts are small, so load their statistics regardless of the size of the read.
SET min_marks_per_part_to_load_statistics = 0;
SET allow_reorder_prewhere_conditions = 1;

DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS tab_dim;

CREATE TABLE tab (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY a SETTINGS auto_statistics_types = 'basic';
CREATE TABLE tab_dim (id UInt64, s String) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = 'basic';

SYSTEM STOP MERGES tab;
SYSTEM STOP MERGES tab_dim;

INSERT INTO tab SELECT number, number, number % 7 FROM numbers(100);
INSERT INTO tab SELECT number, number + 100, number % 7 FROM numbers(100);
INSERT INTO tab SELECT number, number + 200, number % 7 FROM numbers(100);
INSERT INTO tab SELECT number, number + 300, number % 7 FROM numbers(100);

INSERT INTO tab_dim SELECT number, toString(number) FROM numbers(10);
INSERT INTO tab_dim SELECT number, toString(number) FROM numbers(10);

-- An insert keeps the estimates of the part it writes in memory, and they are all that part pruning
-- and `min`, `max` need. Parts that are attached have to load their statistics from disk, like the
-- parts of a table after a server restart.
ALTER TABLE tab DETACH PARTITION ID 'all';
ALTER TABLE tab ATTACH PARTITION ID 'all';

-- Test partition pruning by statistics
SELECT 'statistics disabled', count() FROM tab WHERE b > 1000
SETTINGS use_statistics = 0, use_statistics_for_part_pruning = 0, use_statistics_for_min_max_aggregation = 0, log_comment = '06136_pruning_disabled';

SELECT 'pruning cold', count() FROM tab WHERE b > 1000
SETTINGS use_statistics = 0, use_statistics_for_part_pruning = 1, use_statistics_for_min_max_aggregation = 0, log_comment = '06136_pruning_cold';

SELECT 'pruning warm', count() FROM tab WHERE b > 1000
SETTINGS use_statistics = 0, use_statistics_for_part_pruning = 1, use_statistics_for_min_max_aggregation = 0, log_comment = '06136_pruning_warm';

ALTER TABLE tab DETACH PARTITION ID 'all';
ALTER TABLE tab ATTACH PARTITION ID 'all';

-- Test min/max aggregation by statistics
SELECT 'statistics disabled', min(b), max(b) FROM tab
SETTINGS use_statistics = 0, use_statistics_for_part_pruning = 0, use_statistics_for_min_max_aggregation = 0, log_comment = '06136_min_max_disabled';

SELECT 'min max cold', min(b), max(b) FROM tab
SETTINGS use_statistics = 0, use_statistics_for_part_pruning = 0, use_statistics_for_min_max_aggregation = 1, log_comment = '06136_min_max_cold';

SELECT 'min max warm', min(b), max(b) FROM tab
SETTINGS use_statistics = 0, use_statistics_for_part_pruning = 0, use_statistics_for_min_max_aggregation = 1, log_comment = '06136_min_max_warm';

-- The statistics of all columns of a part may be loaded at once, so the parts are attached again
-- to make the statistics cold for the next query.
ALTER TABLE tab DETACH PARTITION ID 'all';
ALTER TABLE tab ATTACH PARTITION ID 'all';

-- Test PREWHERE reordering by statistics
--     The ordering of `PREWHERE` conditions does not use the estimates kept in the parts.
SELECT 'statistics disabled', count() FROM tab WHERE b > 150 AND c = 3
SETTINGS use_statistics = 0, use_statistics_for_part_pruning = 0, use_statistics_for_min_max_aggregation = 0, log_comment = '06136_prewhere_disabled';

SELECT 'prewhere', count() FROM tab WHERE b > 150 AND c = 3
SETTINGS use_statistics = 1, use_statistics_for_part_pruning = 0, use_statistics_for_min_max_aggregation = 0, log_comment = '06136_prewhere';

ALTER TABLE tab DETACH PARTITION ID 'all';
ALTER TABLE tab ATTACH PARTITION ID 'all';

--     Neither does the ordering of joins, which loads the statistics of the join keys of the parts of both tables.
SELECT 'statistics disabled', count() FROM tab AS l JOIN tab_dim AS r ON l.a = r.id
SETTINGS use_statistics = 0, use_statistics_for_part_pruning = 0, use_statistics_for_min_max_aggregation = 0, log_comment = '06136_join_disabled';

SELECT 'join', count() FROM tab AS l JOIN tab_dim AS r ON l.a = r.id
SETTINGS use_statistics = 1, use_statistics_for_part_pruning = 0, use_statistics_for_min_max_aggregation = 0, log_comment = '06136_join';

SYSTEM FLUSH LOGS query_log;

WITH
    (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active) AS parts,
    (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'tab_dim' AND active) AS dim_parts,
    -- The join reads both tables, every other query only the first one.
    if(log_comment LIKE '06136_join%', parts + dim_parts, parts) AS parts_of_query
SELECT
    log_comment,
    parts > 1 AND dim_parts > 1,
    multiIf(ProfileEvents['LoadedPartStatistics'] = 0, 'no parts', ProfileEvents['LoadedPartStatistics'] % parts_of_query = 0, 'all parts', 'some parts') AS loaded,
    ProfileEvents['LoadedPartStatisticsMicroseconds'] > 0 AS has_load_time,
    -- Reported for every load from disk as well.
    ProfileEvents['LoadedStatisticsMicroseconds'] > 0 AS has_statistics_load_time
FROM system.query_log
WHERE current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment IN ('06136_pruning_disabled', '06136_pruning_cold', '06136_pruning_warm',
        '06136_min_max_disabled', '06136_min_max_cold', '06136_min_max_warm',
        '06136_prewhere_disabled', '06136_prewhere', '06136_join_disabled', '06136_join')
ORDER BY event_time_microseconds;

DROP TABLE tab;
DROP TABLE tab_dim;
