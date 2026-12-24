-- Covers the tree dump of the REPLACE column transformer node
-- (ReplaceColumnTransformerNode::dumpTreeImpl in src/Analyzer/ColumnTransformers.cpp).
-- Expected behaviour of the REPLACE modifier: docs/reference/statements/select/replace_modifier.mdx
-- Expected behaviour of dump_tree and run_passes: docs/reference/statements/explain.mdx, "EXPLAIN QUERY TREE".

-- The documented semantics: each alias replaces the column of the same name, and the replacement
-- expression is evaluated on the original columns, so b becomes twice the original a, not twice a + 1.
SELECT * REPLACE (a + 1 AS a, a * 2 AS b) FROM (SELECT number AS a, number AS b FROM numbers(3)) ORDER BY a;

-- run_passes = 0 dumps the query tree as the builder produced it, before the analyzer resolves the
-- asterisk matcher and drops its column transformers. The REPLACE transformer therefore dumps itself:
-- its node id, the number of replacements, and one named sub-tree per replacement.
EXPLAIN QUERY TREE dump_tree = 1, run_passes = 0
SELECT * REPLACE (a + 1 AS a, a * 2 AS b) FROM (SELECT number AS a, number AS b FROM numbers(3));

-- A single replacement: REPLACEMENTS 1, and the newline that separates two replacement sub-trees
-- is not written after the last one.
EXPLAIN QUERY TREE dump_tree = 1, run_passes = 0
SELECT * REPLACE (a + 1 AS a) FROM (SELECT 1 AS a);

-- Each alias must match one column name, so the same column cannot be replaced twice.
SELECT * REPLACE (a + 1 AS a, a * 2 AS a) FROM (SELECT 1 AS a); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
