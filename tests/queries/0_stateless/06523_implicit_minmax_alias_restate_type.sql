-- `MODIFY COLUMN` that only restates the type (and the expression) of an `ALIAS` column, e.g. to change its
-- comment, does not redefine it: the implicit minmax indices of the alias and of the aliases over it are kept.
-- A real redefinition still drops them.

DROP TABLE IF EXISTS t_alias_restate;

CREATE TABLE t_alias_restate
(
    x UInt64,
    y UInt64,
    b UInt64 ALIAS x + y,
    c UInt64 ALIAS b * 2
)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 1, auto_statistics_types = '', index_granularity = 100;

INSERT INTO t_alias_restate (x, y) SELECT number, number * 2 FROM numbers(1000);

SELECT 'initial';
SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_alias_restate' AND name IN ('auto_minmax_index_b', 'auto_minmax_index_c') ORDER BY name;

ALTER TABLE t_alias_restate MODIFY COLUMN b UInt64 COMMENT 'metadata';
SELECT 'after restating the type';
SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_alias_restate' AND name IN ('auto_minmax_index_b', 'auto_minmax_index_c') ORDER BY name;
SELECT count() FROM t_alias_restate WHERE b = 3 SETTINGS force_data_skipping_indices = 'auto_minmax_index_b';

ALTER TABLE t_alias_restate MODIFY COLUMN b UInt64 ALIAS x + y COMMENT 'same definition';
SELECT 'after restating the definition';
SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_alias_restate' AND name IN ('auto_minmax_index_b', 'auto_minmax_index_c') ORDER BY name;
SELECT count() FROM t_alias_restate WHERE c = 6 SETTINGS force_data_skipping_indices = 'auto_minmax_index_c';

ALTER TABLE t_alias_restate MODIFY COLUMN b UInt64 ALIAS x + y + 1;
SELECT 'after redefining';
SELECT name FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_alias_restate' AND name IN ('auto_minmax_index_b', 'auto_minmax_index_c') ORDER BY name;
SELECT count() FROM t_alias_restate WHERE b = 4;

DROP TABLE t_alias_restate;
