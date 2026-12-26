-- `DROP COLUMN n` drops all columns `n.*`, and with them their implicit min-max indices,
-- instead of refusing the `ALTER` because the index of `n.x` would reference a dropped column.

DROP TABLE IF EXISTS t_nested_prefix;

CREATE TABLE t_nested_prefix (k UInt64, `n.x` UInt64, `n.y` Int32, `m.x` UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS add_minmax_index_for_numeric_columns = 1;
INSERT INTO t_nested_prefix VALUES (1, 2, 3, 4);

SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_nested_prefix' ORDER BY name;

ALTER TABLE t_nested_prefix DROP COLUMN n;
SELECT '-- after DROP COLUMN n';
SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_nested_prefix' ORDER BY name;
SELECT * FROM t_nested_prefix;

-- Whether the index of the re-added `n.x` is created depends on the files left in the parts, so only the data is checked.
ALTER TABLE t_nested_prefix ADD COLUMN `n.x` UInt64 DEFAULT 42;
SELECT '-- after ADD COLUMN n.x';
SELECT * FROM t_nested_prefix WHERE `n.x` = 42;

DROP TABLE t_nested_prefix;
