SET use_query_condition_cache = 0, optimize_move_to_prewhere = 0, session_timezone = 'UTC';

-- The date matches the timestamp only in the time zone of the query.
CREATE TABLE t_key (d Date32, dt DateTime('UTC')) ENGINE = MergeTree
ORDER BY 17 + mapContainsKey(map(dt, 1), d) SETTINGS index_granularity = 1;
INSERT INTO t_key VALUES ('2024-01-02', '2024-01-01 10:00:00');
SELECT 'mapContainsKey', count() FROM t_key WHERE 17 + mapContainsKey(map(dt, 1), d) = 18
SETTINGS session_timezone = 'Pacific/Kiritimati';
DROP TABLE t_key;

CREATE TABLE t_value (d Date32, dt DateTime('UTC')) ENGINE = MergeTree
ORDER BY 17 + mapContainsValue(map(1, dt), d) SETTINGS index_granularity = 1;
INSERT INTO t_value VALUES ('2024-01-02', '2024-01-01 10:00:00');
SELECT 'mapContainsValue', count() FROM t_value WHERE 17 + mapContainsValue(map(1, dt), d) = 18
SETTINGS session_timezone = 'Pacific/Kiritimati';
DROP TABLE t_value;

CREATE TABLE t_remove (d Date32, dt DateTime('UTC')) ENGINE = MergeTree
ORDER BY 17 + length(mapRemove(map(dt, 1), d)) SETTINGS index_granularity = 1;
INSERT INTO t_remove VALUES ('2024-01-02', '2024-01-01 10:00:00');
SELECT 'mapRemove', count() FROM t_remove WHERE 17 + length(mapRemove(map(dt, 1), d)) = 17
SETTINGS session_timezone = 'Pacific/Kiritimati';
DROP TABLE t_remove;

-- Searching dates by date does not compare them with timestamps in the other half of the map.
CREATE TABLE t_dates (d Date32, dt DateTime) ENGINE = MergeTree
ORDER BY 17 + mapContainsKey(map(d, dt), d) + mapContainsValue(map(dt, d), d) + length(mapRemove(map(d, dt), d));
INSERT INTO t_dates VALUES ('2024-01-01', 1704067200);
SELECT 'date to date', count() FROM t_dates
WHERE 17 + mapContainsKey(map(d, dt), d) + mapContainsValue(map(dt, d), d) + length(mapRemove(map(d, dt), d)) = 19
SETTINGS session_timezone = 'Asia/Tokyo', force_primary_key = 1;
DROP TABLE t_dates;
