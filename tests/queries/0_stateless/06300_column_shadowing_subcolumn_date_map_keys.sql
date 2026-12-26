-- A column `a.key_2020` next to a `Map(Date, ...)` column `a`: `2020` is no key of `a`, but `2020.01.01` is, so the name
-- `a.key_2020.01.01` is the key `2020.01.01` of `a` unless `a.key_2020` has an element `01.01`.

DROP TABLE IF EXISTS t_shadow_date_map;

CREATE TABLE t_shadow_date_map (id UInt64, a Map(Date, UInt64), `a.key_2020` String)
ENGINE = MergeTree ORDER BY `a.key_2020.01.01`
SETTINGS share_nested_offsets = 0, index_granularity = 1;
INSERT INTO t_shadow_date_map VALUES (1, map('2020-01-01', 11), '(55)'), (2, map('2020-01-01', 22), '(44)');
ALTER TABLE t_shadow_date_map MODIFY COLUMN `a.key_2020` Tuple(`01.01` UInt64) SETTINGS mutations_sync = 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT count() FROM t_shadow_date_map WHERE `a.key_2020.01.01` = 44;
SELECT countIf(`a.key_2020.01.01` = 44) FROM t_shadow_date_map;
SELECT id, `a.key_2020.01.01` FROM t_shadow_date_map ORDER BY `a.key_2020.01.01` SETTINGS optimize_read_in_order = 1;
DROP TABLE t_shadow_date_map;

CREATE TABLE t_shadow_date_map (id UInt64, a Map(Date32, UInt64), `a.key_2020` Tuple(`01.01` UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS share_nested_offsets = 0;
INSERT INTO t_shadow_date_map VALUES (1, map('2020-01-01', 11), tuple(55)), (2, map('2020-01-01', 22), tuple(44));
ALTER TABLE t_shadow_date_map DROP COLUMN `a.key_2020` SETTINGS mutations_sync = 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
SELECT id, `a.key_2020.01.01` FROM t_shadow_date_map ORDER BY id;
DROP TABLE t_shadow_date_map;
