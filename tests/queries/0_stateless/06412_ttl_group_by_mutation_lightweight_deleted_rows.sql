-- Random settings limits: force_primary_key_reverse_order=(0, 0)
-- A mutation reads the rows removed by a lightweight delete, which a merge never reads.
-- TTL GROUP BY applied by a mutation must not combine deleted and live rows.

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
SELECT k, (k, id) IN ((1, 2), (1, 3), (2, 1), (2, 3)) FROM t_update ORDER BY k;
SELECT k, id, v FROM t_update WHERE NOT _row_exists ORDER BY k, id, v SETTINGS apply_deleted_mask = 0;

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

SELECT '-- a table with a projection';

DROP TABLE IF EXISTS t_projection;
CREATE TABLE t_projection (k UInt64, id UInt64, ts DateTime, v UInt64, PROJECTION p (SELECT * ORDER BY id))
ENGINE = MergeTree ORDER BY (k, id)
TTL ts GROUP BY k SET v = sum(v)
SETTINGS lightweight_mutation_projection_mode = 'rebuild';
SYSTEM STOP TTL MERGES t_projection;

INSERT INTO t_projection VALUES (1, 1, '2099-01-01 00:00:00', 100), (1, 2, '2099-01-01 00:00:01', 200), (1, 3, '2099-01-01 00:00:02', 400), (2, 1, '2099-01-01 00:00:00', 100), (2, 2, '2099-01-01 00:00:01', 200), (2, 3, '2099-01-01 00:00:02', 400);
DELETE FROM t_projection WHERE (k = 1 AND id = 1) OR (k = 2 AND id = 2);

ALTER TABLE t_projection UPDATE ts = ts + 1 WHERE 1;
SELECT k, v FROM t_projection ORDER BY k, v;
SELECT min(ts), max(ts) FROM t_projection;
CHECK TABLE t_projection SETTINGS check_query_single_value_result = 1;
SELECT count() FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_projection' AND active;

ALTER TABLE t_projection UPDATE ts = '2020-01-01 00:00:00' WHERE 1;
SELECT k, v FROM t_projection ORDER BY k, v;
CHECK TABLE t_projection SETTINGS check_query_single_value_result = 1;
SELECT count() FROM system.projection_parts WHERE database = currentDatabase() AND table = 't_projection' AND active;

SELECT '-- SET of a sorting key column';

DROP TABLE IF EXISTS t_set_key;
CREATE TABLE t_set_key (k UInt64, id UInt64, ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY (k, id)
TTL ts GROUP BY k SET id = max(v), v = sum(v);
SYSTEM STOP TTL MERGES t_set_key;

INSERT INTO t_set_key VALUES (1, 1, '2020-01-01 00:00:00', 100), (1, 2, '2099-01-01 00:00:00', 5), (2, 1, '2020-01-01 00:00:00', 1), (2, 2, '2020-01-01 00:00:00', 100), (2, 3, '2020-01-01 00:00:00', 2), (2, 4, '2099-01-01 00:00:00', 3);
DELETE FROM t_set_key WHERE (k = 1 AND id = 1) OR (k = 2 AND id = 2);
SELECT k, id, v FROM t_set_key ORDER BY k, id;

ALTER TABLE t_set_key UPDATE ts = ts + 1 WHERE 1;
SELECT k, id, v FROM t_set_key ORDER BY k, id, v;

DROP TABLE IF EXISTS t_set_key_deleted_first;
CREATE TABLE t_set_key_deleted_first (k UInt64, id UInt64, ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY (k, id)
TTL ts GROUP BY k SET id = max(v), v = sum(v);
SYSTEM STOP TTL MERGES t_set_key_deleted_first;

INSERT INTO t_set_key_deleted_first VALUES (1, 10, '2099-01-01 00:00:00', 100), (1, 20, '2099-01-01 00:00:00', 5);
DELETE FROM t_set_key_deleted_first WHERE id = 10;
ALTER TABLE t_set_key_deleted_first UPDATE ts = '2020-01-01 00:00:00' WHERE 1;
SELECT k, id, v FROM t_set_key_deleted_first ORDER BY k, id, v;

SELECT '-- live rows with different nonzero masks';

DROP TABLE IF EXISTS t_mask;
CREATE TABLE t_mask (k UInt64, id UInt64, ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY (k, id)
TTL ts GROUP BY k SET v = avg(v);
SYSTEM STOP TTL MERGES t_mask;

INSERT INTO t_mask VALUES (1, 1, '2099-01-01 00:00:00', 0), (1, 2, '2099-01-01 00:00:00', 0), (1, 3, '2099-01-01 00:00:00', 30), (1, 4, '2099-01-01 00:00:00', 1000);
DELETE FROM t_mask WHERE id = 4;
ALTER TABLE t_mask UPDATE _row_exists = 2 WHERE id = 3;
SELECT id, _row_exists FROM t_mask ORDER BY id;

ALTER TABLE t_mask UPDATE ts = '2020-01-01 00:00:00' WHERE 1;
SELECT k, v FROM t_mask ORDER BY k, v;

SELECT '-- deleted rows in a mutation that expires no row';

DROP TABLE IF EXISTS t_deleted_key;
CREATE TABLE t_deleted_key (k UInt64, id UInt64, ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY (k, id)
TTL ts GROUP BY k SET id = max(v), v = sum(v);
SYSTEM STOP TTL MERGES t_deleted_key;

INSERT INTO t_deleted_key VALUES (1, 1, '2099-01-01 00:00:00', 100), (1, 2, '2099-01-01 00:00:00', 5);
DELETE FROM t_deleted_key WHERE id = 1;
ALTER TABLE t_deleted_key UPDATE ts = ts + 1 WHERE 1;
SELECT k, id, ts, v, _row_exists FROM t_deleted_key ORDER BY k, id, v SETTINGS apply_deleted_mask = 0;

SELECT '-- a deleted row with a TTL in the future between live rows';

DROP TABLE IF EXISTS t_future;
CREATE TABLE t_future (k UInt64, id UInt64, ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY (k, id)
TTL ts GROUP BY k SET v = avg(v);
SYSTEM STOP TTL MERGES t_future;

INSERT INTO t_future VALUES (1, 1, '2099-01-01 00:00:00', 0), (1, 2, '2099-01-01 00:00:00', 0), (1, 3, '2099-01-01 00:00:00', 1000), (1, 4, '2099-01-01 00:00:00', 30);
DELETE FROM t_future WHERE id = 3;
ALTER TABLE t_future UPDATE ts = '2020-01-01 00:00:00' WHERE id != 3;
SELECT k, v FROM t_future ORDER BY k, v;

DROP TABLE IF EXISTS t_future_materialize;
CREATE TABLE t_future_materialize (k UInt64, id UInt64, ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY (k, id);
SYSTEM STOP TTL MERGES t_future_materialize;

INSERT INTO t_future_materialize VALUES (1, 1, '2020-01-01 00:00:00', 0), (1, 2, '2020-01-01 00:00:00', 0), (1, 3, '2099-01-01 00:00:00', 1000), (1, 4, '2020-01-01 00:00:00', 30);
DELETE FROM t_future_materialize WHERE id = 3;
ALTER TABLE t_future_materialize MODIFY TTL ts GROUP BY k SET v = avg(v) SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_future_materialize MATERIALIZE TTL;
SELECT k, v FROM t_future_materialize ORDER BY k, v;

SELECT '-- a SET expression that fails on the deleted rows alone';

DROP TABLE IF EXISTS t_set_expression;
CREATE TABLE t_set_expression (k UInt64, id UInt64, ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY (k, id)
TTL ts GROUP BY k SET v = intDiv(sum(v), countIf(v > 0)) + count();
SYSTEM STOP TTL MERGES t_set_expression;

INSERT INTO t_set_expression VALUES (1, 1, '2099-01-01 00:00:00', 4), (1, 2, '2099-01-01 00:00:00', 0), (1, 3, '2099-01-01 00:00:00', 8);
DELETE FROM t_set_expression WHERE id = 2;
ALTER TABLE t_set_expression UPDATE ts = '2020-01-01 00:00:00' WHERE 1;
SELECT k, v FROM t_set_expression ORDER BY k, v;

DROP TABLE IF EXISTS t_set_expression_materialize;
CREATE TABLE t_set_expression_materialize (k UInt64, id UInt64, ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY (k, id);
SYSTEM STOP TTL MERGES t_set_expression_materialize;

INSERT INTO t_set_expression_materialize VALUES (1, 1, '2020-01-01 00:00:00', 4), (1, 2, '2020-01-01 00:00:00', 0), (1, 3, '2020-01-01 00:00:00', 8);
DELETE FROM t_set_expression_materialize WHERE id = 2;
ALTER TABLE t_set_expression_materialize MODIFY TTL ts GROUP BY k SET v = intDiv(sum(v), countIf(v > 0)) + count() SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_set_expression_materialize MATERIALIZE TTL;
SELECT k, v FROM t_set_expression_materialize ORDER BY k, v;

SELECT '-- a sorting key over a Nullable column';

DROP TABLE IF EXISTS t_nullable_key;
CREATE TABLE t_nullable_key (k UInt64, id UInt64, a Nullable(Int64), b Int64, ts DateTime, v Int64)
ENGINE = MergeTree ORDER BY (k, ifNull(a, 0) + b)
TTL ts GROUP BY k SET v = sum(v);
SYSTEM STOP TTL MERGES t_nullable_key;

INSERT INTO t_nullable_key VALUES (1, 0, 0, 0, '2099-01-01 00:00:00', 1000), (1, 1, NULL, 10, '2099-01-01 00:00:00', 4), (1, 2, -100, 120, '2099-01-01 00:00:00', 8);
DELETE FROM t_nullable_key WHERE id = 0;
ALTER TABLE t_nullable_key UPDATE ts = '2020-01-01 00:00:00' WHERE 1;
SELECT k, a, b IN (10, 120), v FROM t_nullable_key ORDER BY k;

DROP TABLE IF EXISTS t_nullable_key_materialize;
CREATE TABLE t_nullable_key_materialize (k UInt64, id UInt64, a Nullable(Int64), b Int64, ts DateTime, v Int64)
ENGINE = MergeTree ORDER BY (k, ifNull(a, 0) + b);
SYSTEM STOP TTL MERGES t_nullable_key_materialize;

INSERT INTO t_nullable_key_materialize VALUES (1, 0, 0, 0, '2020-01-01 00:00:00', 1000), (1, 1, NULL, 10, '2020-01-01 00:00:00', 4), (1, 2, -100, 120, '2020-01-01 00:00:00', 8);
DELETE FROM t_nullable_key_materialize WHERE id = 0;
ALTER TABLE t_nullable_key_materialize MODIFY TTL ts GROUP BY k SET v = sum(v) SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_nullable_key_materialize MATERIALIZE TTL;
SELECT k, a, b IN (10, 120), v FROM t_nullable_key_materialize ORDER BY k;

SELECT '-- SET of a Nested sibling of a sorting key column';

DROP TABLE IF EXISTS t_nested_sibling;
CREATE TABLE t_nested_sibling (k UInt64, id UInt64, n Nested(a UInt64, b UInt64), ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY (k, n.a)
TTL ts GROUP BY k SET `n.b` = any(`n.b`), v = sum(v)
SETTINGS share_nested_offsets = 1;
SYSTEM STOP TTL MERGES t_nested_sibling;

INSERT INTO t_nested_sibling VALUES (1, 1, [1], [11], '2099-01-01 00:00:00', 100), (1, 2, [2], [22], '2099-01-01 00:00:00', 5), (1, 3, [3], [33], '2099-01-01 00:00:00', 6);
DELETE FROM t_nested_sibling WHERE id = 1;
ALTER TABLE t_nested_sibling UPDATE ts = '2020-01-01 00:00:00' WHERE 1;
SELECT k, v FROM t_nested_sibling ORDER BY k;
SELECT k, id, n.a, n.b, v FROM t_nested_sibling WHERE NOT _row_exists ORDER BY k, id SETTINGS apply_deleted_mask = 0;

SELECT '-- a group of deleted rows before a group whose SET changes the key';

DROP TABLE IF EXISTS t_deleted_group;
CREATE TABLE t_deleted_group (k UInt64, ts DateTime, v UInt64)
ENGINE = MergeTree ORDER BY k
TTL ts GROUP BY k SET k = max(v), v = sum(v);
SYSTEM STOP TTL MERGES t_deleted_group;

INSERT INTO t_deleted_group VALUES (1, '2099-01-01 00:00:00', 0), (2, '2099-01-01 00:00:00', 0);
DELETE FROM t_deleted_group WHERE k = 1;
ALTER TABLE t_deleted_group UPDATE ts = '2020-01-01 00:00:00' WHERE 1;
SELECT k, v FROM t_deleted_group ORDER BY k;

DROP TABLE t_update;
DROP TABLE t_materialize;
DROP TABLE t_patch;
DROP TABLE t_projection;
DROP TABLE t_set_key;
DROP TABLE t_set_key_deleted_first;
DROP TABLE t_mask;
DROP TABLE t_deleted_key;
DROP TABLE t_future;
DROP TABLE t_future_materialize;
DROP TABLE t_set_expression;
DROP TABLE t_set_expression_materialize;
DROP TABLE t_nullable_key;
DROP TABLE t_nullable_key_materialize;
DROP TABLE t_nested_sibling;
DROP TABLE t_deleted_group;
