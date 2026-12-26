-- Tags: no-ordinary-database, no-replicated-database, no-shared-merge-tree, no-fasttest
-- Tag no-ordinary-database: a UNIQUE KEY table lives in an Atomic database, as in every other unique_key test
-- Tag no-replicated-database: DELETE on a UNIQUE KEY table is refused in a Replicated database
-- Tag no-shared-merge-tree: deleteByUniqueKey is a StorageMergeTree path, SharedMergeTree does not take it
-- Tag no-fasttest: a UNIQUE KEY table needs a ZooKeeper configuration (NO_ELEMENTS_IN_CONFIG without one)

-- What may stand on the right of `IN` in a DELETE on a UNIQUE KEY table. Specification: the comment above
-- `StorageMergeTree::deleteByUniqueKey` in src/Storages/MergeTree/UniqueKey/UniqueKeyDelete.cpp -- supported are
-- "`IN` / `NOT IN` with constants: `id IN (1, 2)`, `id IN [1, 2]`, `id IN {ids:Array(UInt64)}`,
-- `id IN CAST([1, 2], 'Array(UInt64)')`", refused is "anything else on the right of `IN`", because a set that
-- another query builds can be cut short by that query's own limits and a truncated `NOT IN` set would delete rows
-- that must stay. The rule reads the AST before any analysis, so a `CAST` of a shape it does not allow is refused
-- and never reaches type checking.
-- 04155_unique_key_delete and 04193_unique_key_delete_scan cover a literal, a query parameter and
-- `CAST(literal, 'literal')`. Covered here: the `tuple` and `array` function forms, which are constant sets, and
-- three `CAST` shapes that are not.

SET enable_unique_key = 1;

DROP TABLE IF EXISTS uk_const_set;

CREATE TABLE uk_const_set (id UInt64)
ENGINE = MergeTree
UNIQUE KEY (id)
ORDER BY (id);

INSERT INTO uk_const_set SELECT number FROM numbers(8);

-- Accepted: `tuple(...)` and `array(...)` of literals are constant sets, as a parenthesised list and a `[...]`
-- literal are. Red if either DELETE is refused, or runs and leaves its rows behind.
-- (`(1, 2)` and `[3, 4]` are folded into one literal by the parser; `tuple(1, 2)` and `array(3, 4)` are not.)
DELETE FROM uk_const_set WHERE id IN tuple(1, 2);
SELECT 'after_tuple' AS step, arraySort(groupArray(id)) AS ids FROM uk_const_set;

DELETE FROM uk_const_set WHERE id IN array(3, 4);
SELECT 'after_array' AS step, arraySort(groupArray(id)) AS ids FROM uk_const_set;

-- Refused: a `CAST` whose shape the rule does not allow. Red if any of these three runs: it would delete id 7.
-- Three arguments, where the query-parameter form `_CAST(literal, 'T')` has two.
DELETE FROM uk_const_set WHERE id IN _CAST([7], 'Array(UInt64)', 3); -- { serverError SUPPORT_IS_DISABLED }
-- The cast source is computed, not a constant set.
DELETE FROM uk_const_set WHERE id IN CAST(toString(7), 'Array(UInt64)'); -- { serverError SUPPORT_IS_DISABLED }
-- The type name is computed, not a literal.
DELETE FROM uk_const_set WHERE id IN CAST([7], concat('Array(UInt', '64)')); -- { serverError SUPPORT_IS_DISABLED }

SELECT 'survivors' AS step, arraySort(groupArray(id)) AS ids FROM uk_const_set;

DROP TABLE uk_const_set;
