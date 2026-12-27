-- Tags: zookeeper

-- `generateSerialID` asks Keeper to increment the counter of the series with one request, if Keeper has the `Increment` request.
-- Otherwise it reads the counter and writes it back if nobody has changed it in the meantime, and repeats when somebody has.

-- The values of a series are consecutive, whatever number of them a query generates.
SELECT generateSerialID(currentDatabase() || '_increment');
SELECT generateSerialID(currentDatabase() || '_increment') FROM numbers(3);
SELECT min(id), max(id), count(), uniqExact(id) FROM (SELECT generateSerialID(currentDatabase() || '_increment') AS id FROM numbers(100000));
SELECT generateSerialID(currentDatabase() || '_increment');

-- Many blocks of a query generate the values at the same time: every value is generated once, and no value is skipped.
SELECT min(id), max(id), count(), uniqExact(id)
FROM (SELECT generateSerialID(currentDatabase() || '_concurrent') AS id FROM numbers_mt(200000))
SETTINGS max_threads = 8, max_block_size = 1000;

-- The counter is UInt64, and the request of Keeper has the range of Int64: the values are consecutive across this boundary.
SELECT generateSerialID(currentDatabase() || '_boundary', 9223372036854775800) FROM numbers(7);
SELECT generateSerialID(currentDatabase() || '_boundary') FROM numbers(3);
SELECT generateSerialID(currentDatabase() || '_boundary');

-- The request is used if and only if Keeper advertises it, and then the counter is not written in another way.
SYSTEM FLUSH LOGS zookeeper_log;
WITH
    (SELECT has(enabled_feature_flags, 'INCREMENT') FROM system.zookeeper_connection WHERE name = 'default') AS is_advertised,
    (
        SELECT count() FROM system.zookeeper_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'Request' AND op_num = 'Increment' AND endsWith(path, '/' || currentDatabase() || '_concurrent')
    ) AS increments,
    (
        SELECT count() FROM system.zookeeper_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600 AND type = 'Request' AND op_num = 'Set' AND endsWith(path, '/' || currentDatabase() || '_concurrent')
    ) AS writes
SELECT (increments > 0) = is_advertised, (writes = 0) = is_advertised;
