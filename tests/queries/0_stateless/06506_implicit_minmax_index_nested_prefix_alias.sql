-- An implicit minmax index is not generated for an ALIAS column that reads the prefix of a flattened `Nested` column,
-- because an INSERT cannot compute it. An ALIAS over a member of the `Nested` column keeps its index.

SET flatten_nested = 1;

DROP TABLE IF EXISTS t_nested_prefix_alias;

CREATE TABLE t_nested_prefix_alias
(
    id UInt64,
    items Nested(sku String, qty UInt32),
    item_count UInt64 ALIAS length(items),
    total_qty UInt64 ALIAS arraySum(i -> i.qty, items),
    sum_qty UInt64 ALIAS arraySum(items.qty)
)
ENGINE = MergeTree ORDER BY id
SETTINGS add_minmax_index_for_numeric_columns = 1;

SELECT name, expr FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_nested_prefix_alias' ORDER BY name;

INSERT INTO t_nested_prefix_alias (id, `items.sku`, `items.qty`) VALUES (1, ['a', 'b'], [1, 2]), (2, ['c'], [5]);

SELECT id, item_count, total_qty, sum_qty FROM t_nested_prefix_alias ORDER BY id;
SELECT id FROM t_nested_prefix_alias WHERE sum_qty = 5;

DROP TABLE t_nested_prefix_alias;
