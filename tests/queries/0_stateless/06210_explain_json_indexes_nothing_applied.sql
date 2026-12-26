-- Tags: no-parallel-replicas
-- Tag no-parallel-replicas: with parallel replicas the MergeTree read becomes another plan node, so
-- EXPLAIN json = 1 shows a different document (01786_explain_merge_tree.sh is tagged for the same reason).

-- docs/reference/statements/explain.mdx, EXPLAIN PLAN with json = 1: "With indexes = 1, the Indexes
-- key is added. It contains an array of used indexes." A table with no primary key, no partition key
-- and no skip index uses none of them, so the read step of such a query carries no Indexes key at all,
-- while the same query over a primary key carries one. The same section of the document asks for
-- use_query_condition_cache = 0 and use_skip_indexes_on_data_read = 0 together with indexes = 1.

SET use_query_condition_cache = 0, use_skip_indexes_on_data_read = 0;

DROP TABLE IF EXISTS t_without_index;
DROP TABLE IF EXISTS t_with_primary_key;

-- auto_statistics_types is pinned empty (CI randomizes it): with automatic statistics the first table
-- would have something to apply and would report a Statistics index. The implicit minmax index is
-- disabled for the same reason: the first table would otherwise have a skip index on `a`.
CREATE TABLE t_without_index (a UInt32, b String) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS auto_statistics_types = '', add_minmax_index_for_numeric_columns = 0;
CREATE TABLE t_with_primary_key (a UInt32, b String) ENGINE = MergeTree ORDER BY a
    SETTINGS auto_statistics_types = '';

INSERT INTO t_without_index VALUES (1, 'x'), (2, 'y');
INSERT INTO t_with_primary_key VALUES (1, 'x'), (2, 'y');

-- The read step is in the plan and it has no Indexes key: nothing was applied, nothing is shown.
SELECT countSubstrings(explain, '"ReadFromMergeTree"'), countSubstrings(explain, '"Indexes"')
FROM (EXPLAIN json = 1, indexes = 1 SELECT b FROM t_without_index WHERE a = 1);

-- The same query over a primary key: the key is used, so the step reports exactly one Indexes key.
SELECT countSubstrings(explain, '"ReadFromMergeTree"'), countSubstrings(explain, '"Indexes"')
FROM (EXPLAIN json = 1, indexes = 1 SELECT b FROM t_with_primary_key WHERE a = 1);

DROP TABLE t_without_index;
DROP TABLE t_with_primary_key;
