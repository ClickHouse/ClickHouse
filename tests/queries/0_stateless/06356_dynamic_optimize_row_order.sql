-- Covers the stable ascending sort that MergeTree's row-order optimizer
-- (table setting `optimize_row_order`) applies to a `Dynamic` column: the
-- optimizer reorders the rows of every non-key column inside each range of
-- equal primary-key values, so the resulting physical row order is visible
-- in a SELECT without ORDER BY.
--
-- Expected order of `Dynamic` values (docs/reference/data-types/dynamic.mdx,
-- section "Using Dynamic type in ORDER BY and GROUP BY"): values of different
-- underlying types are ordered by type name, values of the same underlying
-- type are ordered by the value. Here 'Int64' < 'String'.

-- `force_primary_key_reverse_order` changes the physical order of the data,
-- and the tests below read the physical order.
SET force_primary_key_reverse_order = 0;
-- One insert thread, so the VALUES block becomes exactly one part.
SET max_insert_threads = 1;

SELECT 'ascending inside each equal primary key range';

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    k UInt8,
    d Dynamic
)
ENGINE = MergeTree
ORDER BY k
-- Disable add_minmax_index_for_numeric_columns since it affects the column order.
SETTINGS optimize_row_order = 1, add_minmax_index_for_numeric_columns = 0;

INSERT INTO tab VALUES (1, 'b'), (1, 3), (1, 'a'), (1, 1), (1, 2), (2, 'z'), (2, 5), (2, 'y');

-- No ORDER BY: this reads the physical row order the optimizer produced.
SELECT k, d, dynamicType(d) FROM tab SETTINGS max_threads = 1;

DROP TABLE tab;

SELECT 'control: optimizer disabled keeps the insert order';

DROP TABLE IF EXISTS tab_control;

CREATE TABLE tab_control
(
    k UInt8,
    d Dynamic
)
ENGINE = MergeTree
ORDER BY k
SETTINGS optimize_row_order = 0, add_minmax_index_for_numeric_columns = 0;

INSERT INTO tab_control VALUES (1, 'b'), (1, 3), (1, 'a'), (1, 1), (1, 2), (2, 'z'), (2, 5), (2, 'y');

SELECT k, d, dynamicType(d) FROM tab_control SETTINGS max_threads = 1;

DROP TABLE tab_control;

SELECT 'refinement inside the equal ranges left by the previous column';

-- `g` is sorted first (the optimizer starts with the column of the lowest
-- estimated cardinality), so the `Dynamic` column is sorted only inside the
-- ranges of equal `g`: the Int64 and String values of the two `g` groups must
-- not interleave.
DROP TABLE IF EXISTS tab_ranges;

CREATE TABLE tab_ranges
(
    k UInt8,
    g UInt8,
    d Dynamic
)
ENGINE = MergeTree
ORDER BY k
SETTINGS optimize_row_order = 1, add_minmax_index_for_numeric_columns = 0;

INSERT INTO tab_ranges VALUES (1, 2, 'b'), (1, 1, 'q'), (1, 2, 5), (1, 1, 7), (1, 2, 'a'), (1, 1, 'p'), (1, 2, 4), (1, 1, 6);

SELECT k, g, d, dynamicType(d) FROM tab_ranges SETTINGS max_threads = 1;

DROP TABLE tab_ranges;
