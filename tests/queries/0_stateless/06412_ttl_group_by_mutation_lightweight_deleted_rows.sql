-- A mutation reads the rows removed by a lightweight delete, which a merge never reads.
-- TTL GROUP BY applied by a mutation must aggregate only the live rows, as a merge does.

SET mutations_sync = 2, alter_sync = 2, lightweight_deletes_sync = 2;

SELECT '-- ALTER UPDATE of the TTL input';

DROP TABLE IF EXISTS t_update;
CREATE TABLE t_update (k UInt64, id UInt64, ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY (k, id)
TTL ts GROUP BY k SET v = sum(v);
SYSTEM STOP TTL MERGES t_update;

INSERT INTO t_update VALUES (1, 1, '2099-01-01 00:00:00', 100), (1, 2, '2099-01-01 00:00:01', 200), (1, 3, '2099-01-01 00:00:02', 400), (2, 1, '2099-01-01 00:00:00', 100), (2, 2, '2099-01-01 00:00:01', 200), (2, 3, '2099-01-01 00:00:02', 400);
DELETE FROM t_update WHERE (k = 1 AND id = 1) OR (k = 2 AND id = 2);
SELECT k, v FROM t_update ORDER BY k, v;

ALTER TABLE t_update UPDATE ts = '2020-01-01 00:00:00' WHERE 1;
SELECT k, v FROM t_update ORDER BY k, v;

SELECT '-- MATERIALIZE TTL';

DROP TABLE IF EXISTS t_materialize;
CREATE TABLE t_materialize (k UInt64, id UInt64, ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY (k, id)
TTL ts GROUP BY k SET v = sum(v);
SYSTEM STOP TTL MERGES t_materialize;

INSERT INTO t_materialize VALUES (1, 1, '2099-01-01 00:00:00', 100), (1, 2, '2099-01-01 00:00:01', 200), (1, 3, '2099-01-01 00:00:02', 400), (2, 1, '2099-01-01 00:00:00', 100), (2, 2, '2099-01-01 00:00:01', 200), (2, 3, '2099-01-01 00:00:02', 400);
DELETE FROM t_materialize WHERE (k = 1 AND id = 1) OR (k = 2 AND id = 2);

ALTER TABLE t_materialize MODIFY TTL ts - INTERVAL 100 YEAR GROUP BY k SET v = sum(v) SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_materialize MATERIALIZE TTL;
SELECT k, v FROM t_materialize ORDER BY k, v;

SELECT '-- a deleted row that is not expired, between two expired rows of one group';

DROP TABLE IF EXISTS t_inside;
CREATE TABLE t_inside (k UInt64, id UInt64, ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY (k, id)
TTL ts GROUP BY k SET v = sum(v);
SYSTEM STOP TTL MERGES t_inside;

INSERT INTO t_inside VALUES (3, 1, '2099-01-01 00:00:00', 10), (3, 2, '2099-01-01 00:00:00', 20), (3, 3, '2099-01-01 00:00:00', 30);
DELETE FROM t_inside WHERE id = 2;

ALTER TABLE t_inside UPDATE ts = '2020-01-01 00:00:00' WHERE id != 2;
SELECT k, v FROM t_inside ORDER BY k, v;

SELECT '-- a lightweight delete stored in a patch part';

SET enable_lightweight_update = 1;

DROP TABLE IF EXISTS t_patch;
CREATE TABLE t_patch (k UInt64, id UInt64, ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY (k, id)
TTL ts GROUP BY k SET v = sum(v)
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
SYSTEM STOP TTL MERGES t_patch;

INSERT INTO t_patch VALUES (1, 1, '2099-01-01 00:00:00', 100), (1, 2, '2099-01-01 00:00:01', 200), (1, 3, '2099-01-01 00:00:02', 400), (2, 1, '2099-01-01 00:00:00', 100), (2, 2, '2099-01-01 00:00:01', 200), (2, 3, '2099-01-01 00:00:02', 400);
DELETE FROM t_patch WHERE (k = 1 AND id = 1) OR (k = 2 AND id = 2) SETTINGS lightweight_delete_mode = 'lightweight_update_force';
SELECT count() > 0 FROM system.parts WHERE database = currentDatabase() AND table = 't_patch' AND active AND startsWith(partition_id, 'patch');

ALTER TABLE t_patch UPDATE ts = '2020-01-01 00:00:00' WHERE 1;
SELECT k, v FROM t_patch ORDER BY k, v;

DROP TABLE t_update;
DROP TABLE t_materialize;
DROP TABLE t_inside;
DROP TABLE t_patch;
