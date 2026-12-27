-- Tags: zookeeper, no-shared-merge-tree, no-replicated-database
-- no-shared-merge-tree: the test is about another table engine.
-- no-replicated-database: the replicas are created with explicit replica names.

-- When the target of a materialized view (directly or behind an `Alias` table) cannot reach the quorum of an `INSERT`,
-- the `INSERT` is rejected before the source table writes anything.

SET enable_simple_replicated_merge_tree = 1;

CREATE TABLE target_r1 (k UInt64, v String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/target', 'r1') ORDER BY k;
CREATE TABLE target_r2 (k UInt64, v String) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/target', 'r2') ORDER BY k;

CREATE TABLE src (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
CREATE MATERIALIZED VIEW mv TO target_r1 AS SELECT k, v FROM src;

INSERT INTO src SETTINGS insert_quorum = 3, materialized_views_ignore_errors = 0 VALUES (1, 'a'); -- { serverError TOO_FEW_LIVE_REPLICAS }
SELECT count() FROM src;
SELECT count() FROM target_r1;

CREATE TABLE target_alias ENGINE = Alias('target_r1');
CREATE TABLE alias_src (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
CREATE MATERIALIZED VIEW alias_mv TO target_alias AS SELECT k, v FROM alias_src;

INSERT INTO alias_src SETTINGS insert_quorum = 3, materialized_views_ignore_errors = 0 VALUES (2, 'b'); -- { serverError TOO_FEW_LIVE_REPLICAS }
SELECT count() FROM alias_src;

-- The quorum that the replicas can reach.
INSERT INTO src SETTINGS insert_quorum = 2 VALUES (3, 'c');
SELECT count() FROM src;
SELECT * FROM target_r2 ORDER BY k;

DROP TABLE alias_mv;
DROP TABLE alias_src;
DROP TABLE target_alias;
DROP TABLE mv;
DROP TABLE src;
DROP TABLE target_r1 SYNC;
DROP TABLE target_r2 SYNC;
