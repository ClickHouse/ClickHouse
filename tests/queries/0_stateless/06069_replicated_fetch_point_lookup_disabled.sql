-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: checks per-replica parts lookups in Keeper.
-- no-replicated-database: uses explicit replica names on one server.

-- With `replicated_fetches_point_lookup` disabled, a fetch lists the parts of the source replica
-- and does not check the expected part by name, although the source has exactly that part.
-- With the setting enabled, the same fetches do not list (05479_replicated_fetch_point_lookup).

SET insert_keeper_fault_injection_probability = 0;

DROP TABLE IF EXISTS point_fetch_disabled_source SYNC;
DROP TABLE IF EXISTS point_fetch_disabled_replica SYNC;
DROP TABLE IF EXISTS point_fetch_disabled_marker;

CREATE TABLE point_fetch_disabled_source (p UInt32, n UInt32)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/point_fetch_disabled', 'source')
PARTITION BY p ORDER BY n
SETTINGS old_parts_lifetime = 3600;

CREATE TABLE point_fetch_disabled_replica AS point_fetch_disabled_source
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/point_fetch_disabled', 'replica')
PARTITION BY p ORDER BY n
SETTINGS old_parts_lifetime = 3600, replicated_fetches_point_lookup = 0;

CREATE TABLE point_fetch_disabled_marker (t DateTime64(6)) ENGINE = Memory;
SYSTEM SYNC REPLICA point_fetch_disabled_replica LIGHTWEIGHT;
SYSTEM STOP MERGES point_fetch_disabled_source;
SYSTEM STOP MERGES point_fetch_disabled_replica;
SYSTEM STOP FETCHES point_fetch_disabled_replica;

-- One part per partition, all of them queued as `GET_PART` on the replica.
INSERT INTO point_fetch_disabled_source SELECT number, number FROM numbers(4);
-- Both replicas share `system.zookeeper_log`. Wait for the source to check its own
-- `GET_PART` entries so its `Exists` requests stay outside the fetch window.
SYSTEM SYNC REPLICA point_fetch_disabled_source LIGHTWEIGHT;
SYSTEM SYNC REPLICA point_fetch_disabled_replica PULL;

INSERT INTO point_fetch_disabled_marker SELECT now64(6);
SYSTEM START FETCHES point_fetch_disabled_replica;
SYSTEM SYNC REPLICA point_fetch_disabled_replica LIGHTWEIGHT;
SYSTEM FLUSH LOGS zookeeper_log;

SELECT 'fetched parts', count(), sum(n) FROM point_fetch_disabled_replica;
SELECT 'listing without point lookups',
    countIf(op_num IN ('List', 'SimpleList', 'FilteredList', 'FilteredListWithStatsAndData', 'ListWithOptions')
        AND path = '/clickhouse/tables/' || currentDatabase() || '/point_fetch_disabled/replicas/source/parts') > 0
    AND countIf(op_num = 'Exists') = 0
FROM system.zookeeper_log
WHERE event_date >= yesterday()
    AND event_time >= (SELECT max(t) FROM point_fetch_disabled_marker)
    AND type = 'Request'
    AND (path = '/clickhouse/tables/' || currentDatabase() || '/point_fetch_disabled/replicas/source/parts'
        OR startsWith(path, '/clickhouse/tables/' || currentDatabase() || '/point_fetch_disabled/replicas/source/parts/'));

DROP TABLE point_fetch_disabled_replica SYNC;
DROP TABLE point_fetch_disabled_source SYNC;
DROP TABLE point_fetch_disabled_marker;
