-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- The `replace_replicated_merge_tree_with_simple_replicated_merge_tree` setting creates the tables of the `Replicated*MergeTree` family
-- with the corresponding `SimpleReplicated*MergeTree` table engine. The usual tests of `ReplicatedMergeTree` are run with this setting,
-- and `SimpleReplicated` is replaced with `Replicated` in their output, so the test does not print the names of the engines as is.

DROP TABLE IF EXISTS mv SYNC;
DROP TABLE IF EXISTS t_ordinary SYNC;
DROP TABLE IF EXISTS t_replacing SYNC;
DROP TABLE IF EXISTS t_summing SYNC;
DROP TABLE IF EXISTS t_aggregating SYNC;
DROP TABLE IF EXISTS t_collapsing SYNC;
DROP TABLE IF EXISTS t_versioned_collapsing SYNC;
DROP TABLE IF EXISTS t_coalescing SYNC;
DROP TABLE IF EXISTS t_not_replicated SYNC;
DROP TABLE IF EXISTS t_not_replaced SYNC;

-- The setting is enough: the setting that allows the experimental engines is not needed.
SET enable_simple_replicated_merge_tree = 0, replace_replicated_merge_tree_with_simple_replicated_merge_tree = 1;

CREATE TABLE t_ordinary (key UInt64, value UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_ordinary', 'r1') ORDER BY key;
CREATE TABLE t_replacing (key UInt64, value UInt64) ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{database}/t_replacing', 'r1', value) ORDER BY key;
CREATE TABLE t_summing (key UInt64, value UInt64) ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{database}/t_summing', 'r1') ORDER BY key;
CREATE TABLE t_aggregating (key UInt64, value SimpleAggregateFunction(max, UInt64)) ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{database}/t_aggregating', 'r1') ORDER BY key;
CREATE TABLE t_collapsing (key UInt64, sign Int8) ENGINE = ReplicatedCollapsingMergeTree('/clickhouse/tables/{database}/t_collapsing', 'r1', sign) ORDER BY key;
CREATE TABLE t_versioned_collapsing (key UInt64, sign Int8, version UInt64) ENGINE = ReplicatedVersionedCollapsingMergeTree('/clickhouse/tables/{database}/t_versioned_collapsing', 'r1', sign, version) ORDER BY key;
CREATE TABLE t_coalescing (key UInt64, value Nullable(UInt64)) ENGINE = ReplicatedCoalescingMergeTree('/clickhouse/tables/{database}/t_coalescing', 'r1') ORDER BY key;

-- The other engines are not replaced.
CREATE TABLE t_not_replicated (key UInt64, value UInt64) ENGINE = MergeTree ORDER BY key;

-- The engine of the inner table of a materialized view is replaced as well.
CREATE MATERIALIZED VIEW mv ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/mv', 'r1') ORDER BY key AS SELECT key, value FROM t_not_replicated;

SET replace_replicated_merge_tree_with_simple_replicated_merge_tree = 0;

CREATE TABLE t_not_replaced (key UInt64, value UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_not_replaced', 'r1') ORDER BY key;

SELECT
    if(name LIKE '.inner%', 'the inner table of mv', name) AS table_name,
    startsWith(engine, 'SimpleReplicated') AS is_replaced,
    replaceRegexpOne(engine, '^(Simple)?Replicated', '') AS engine_without_prefix
FROM system.tables
WHERE database = currentDatabase() AND name != 'mv'
ORDER BY table_name;

-- A table with the replaced engine works.
INSERT INTO t_ordinary VALUES (1, 10), (2, 20);
INSERT INTO t_not_replicated VALUES (3, 30);
SELECT 't_ordinary', count(), sum(value) FROM t_ordinary;
SELECT 'mv', count(), sum(value) FROM mv;

-- The setting does not change the tables that exist.
SET replace_replicated_merge_tree_with_simple_replicated_merge_tree = 1;
DETACH TABLE t_not_replaced SYNC;
ATTACH TABLE t_not_replaced;
SELECT 't_not_replaced after it is attached', startsWith(engine, 'SimpleReplicated') FROM system.tables WHERE database = currentDatabase() AND name = 't_not_replaced';

DROP TABLE mv SYNC;
DROP TABLE t_ordinary SYNC;
DROP TABLE t_replacing SYNC;
DROP TABLE t_summing SYNC;
DROP TABLE t_aggregating SYNC;
DROP TABLE t_collapsing SYNC;
DROP TABLE t_versioned_collapsing SYNC;
DROP TABLE t_coalescing SYNC;
DROP TABLE t_not_replicated SYNC;
DROP TABLE t_not_replaced SYNC;
