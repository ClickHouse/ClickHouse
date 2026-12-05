-- Tags: no-replicated-database
-- no-replicated-database: an `ALTER` mixing `ATTACH PARTITION` with other commands is executed as a replicated
-- DDL in a `Replicated` database, which does not support `ATTACH PARTITION` from the `detached` directory.

-- A matched partition that grows after the check, by an earlier command of the same `ALTER`, is checked again.
DROP TABLE IF EXISTS t_dpw_limit_attach;
CREATE TABLE t_dpw_limit_attach (p UInt32, s String) ENGINE = MergeTree ORDER BY tuple() PARTITION BY p;
INSERT INTO t_dpw_limit_attach SELECT 1, randomString(100) FROM numbers(1000);
ALTER TABLE t_dpw_limit_attach DETACH PARTITION 1;
INSERT INTO t_dpw_limit_attach VALUES (1, 'a');

ALTER TABLE t_dpw_limit_attach ATTACH PARTITION 1, DROP PARTITION WHERE _partition_value.1 = 1 SETTINGS max_partition_size_to_drop = 10000; -- { serverError TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT }
SELECT 'limit attach', count() FROM t_dpw_limit_attach;

ALTER TABLE t_dpw_limit_attach DETACH PARTITION 1;
INSERT INTO t_dpw_limit_attach VALUES (1, 'b');
ALTER TABLE t_dpw_limit_attach ATTACH PARTITION 1, DETACH PARTITION WHERE _partition_value.1 = 1 SETTINGS max_partition_size_to_drop = 10000; -- { serverError TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT }
SELECT 'limit attach', count() FROM t_dpw_limit_attach;

DROP TABLE t_dpw_limit_attach;
