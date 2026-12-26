-- An implicit min-max index is not generated over an ALIAS with IN a table, like an explicit index over it; IN a literal set keeps it.

DROP TABLE IF EXISTS t_alias_reads_table;
DROP TABLE IF EXISTS t_alias_keys;

CREATE TABLE t_alias_keys (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias_keys SELECT number FROM numbers(5000);

CREATE TABLE t_alias_reads_table
(
    id UInt64,
    value UInt64,
    outside UInt8 ALIAS id NOT IN t_alias_keys,
    parity UInt8 ALIAS id % 2,
    lit UInt8 ALIAS id IN (1, 2, 3)
)
ENGINE = MergeTree ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 1;

INSERT INTO t_alias_keys SELECT number FROM numbers(5000, 5000);
INSERT INTO t_alias_reads_table SELECT number, number FROM numbers(100000);

SELECT 'create', name FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table = 't_alias_reads_table'
    AND name IN ('auto_minmax_index_outside', 'auto_minmax_index_inside', 'auto_minmax_index_parity', 'auto_minmax_index_lit')
ORDER BY name;
SELECT count() FROM t_alias_reads_table WHERE id IN t_alias_keys;
SELECT count() FROM t_alias_reads_table WHERE id NOT IN t_alias_keys;
SELECT count() FROM t_alias_reads_table WHERE parity = 1;
SELECT count() FROM t_alias_reads_table WHERE lit = 1;

DETACH TABLE t_alias_reads_table;
ATTACH TABLE t_alias_reads_table;

SELECT 'attach', name FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table = 't_alias_reads_table'
    AND name IN ('auto_minmax_index_outside', 'auto_minmax_index_inside', 'auto_minmax_index_parity', 'auto_minmax_index_lit')
ORDER BY name;
SELECT count() FROM t_alias_reads_table WHERE id IN t_alias_keys;

ALTER TABLE t_alias_reads_table ADD COLUMN inside UInt8 ALIAS id IN t_alias_keys;

SELECT 'alter', name FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table = 't_alias_reads_table'
    AND name IN ('auto_minmax_index_outside', 'auto_minmax_index_inside', 'auto_minmax_index_parity', 'auto_minmax_index_lit')
ORDER BY name;
SELECT count() FROM t_alias_reads_table WHERE id IN t_alias_keys;

DROP TABLE t_alias_reads_table;
DROP TABLE t_alias_keys;

-- The referenced table is empty at CREATE (#138642): an index over the set built then would skip
-- granules with matching rows, which needs granules smaller than the 10000 keys.
DROP TABLE IF EXISTS t_alias_reads_empty;
DROP TABLE IF EXISTS t_alias_empty_keys;

CREATE TABLE t_alias_empty_keys (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_alias_reads_empty (id UInt64, value UInt64, outside UInt8 ALIAS id NOT IN t_alias_empty_keys)
ENGINE = MergeTree ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 1, index_granularity = 8192;

INSERT INTO t_alias_empty_keys SELECT number FROM numbers(10000);
INSERT INTO t_alias_reads_empty SELECT number, number FROM numbers(100000);

SELECT 'empty at create', count() FROM t_alias_reads_empty WHERE id IN t_alias_empty_keys;

DROP TABLE t_alias_reads_empty;
DROP TABLE t_alias_empty_keys;
