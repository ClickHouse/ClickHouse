-- Tags: zookeeper, no-fasttest, no-replicated-database, no-shared-merge-tree
-- Tag no-fasttest: the base directory of custom local disks is not configured in fasttest
-- Tag no-replicated-database: DETACH TABLE
-- Tag no-shared-merge-tree: the disks of the test are local

-- The stored definition of a disk identifies the disk when the table is loaded, so `ALTER TABLE ... MODIFY SETTING disk`
-- has to store it in the same form as `CREATE TABLE`. Otherwise the table does not find its disk or its data.

DROP TABLE IF EXISTS t_mt SYNC;
DROP TABLE IF EXISTS t_rmt SYNC;

SELECT 'MergeTree';
CREATE TABLE t_mt (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS disk = disk(name = '06564_mt', type = cache, path = '06564_mt/', max_size = '100Mi',
    disk = disk(type = local_blob_storage, path = '/var/lib/clickhouse/disks/06564_mt/'));
INSERT INTO t_mt SELECT number FROM numbers(100);

ALTER TABLE t_mt MODIFY SETTING disk = disk(name = '06564_mt', type = cache, path = '06564_mt/', max_size = '100Mi',
    disk = disk(type = local_blob_storage, path = '/var/lib/clickhouse/disks/06564_mt/', _server_credentials_allowed = 1));
SELECT create_table_query LIKE '%credentials_allowed%' FROM system.tables WHERE database = currentDatabase() AND name = 't_mt';

DETACH TABLE t_mt;
ATTACH TABLE t_mt;
SELECT count() FROM t_mt;

SELECT 'ReplicatedMergeTree';
CREATE TABLE t_rmt (x UInt8) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_rmt', '1') ORDER BY x
SETTINGS disk = disk(name = '06564_rmt', type = cache, path = '06564_rmt/', max_size = '100Mi',
    disk = disk(type = local_blob_storage, path = '/var/lib/clickhouse/disks/06564_rmt/'));
INSERT INTO t_rmt SELECT number FROM numbers(100);

ALTER TABLE t_rmt MODIFY SETTING disk = disk(name = '06564_rmt', type = cache, path = '06564_rmt/', max_size = '100Mi',
    disk = disk(type = local_blob_storage, path = '/var/lib/clickhouse/disks/06564_rmt/', _server_credentials_allowed = 1));
SELECT create_table_query LIKE '%credentials_allowed%' FROM system.tables WHERE database = currentDatabase() AND name = 't_rmt';

DETACH TABLE t_rmt;
ATTACH TABLE t_rmt;
SELECT count() FROM t_rmt;

DROP TABLE t_mt SYNC;
DROP TABLE t_rmt SYNC;
