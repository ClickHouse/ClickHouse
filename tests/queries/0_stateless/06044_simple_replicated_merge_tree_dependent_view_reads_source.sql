-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the test is about another table engine.

-- A materialized view that depends on the table reads the table itself (it joins the inserted block back to the table).
-- With `wait_for_part_commit_in_dependent_materialized_views` the part of a block is added to the table
-- before the block is passed to the views, so the view sees the rows of every block.

SET enable_simple_replicated_merge_tree = 1, async_insert = 0;

DROP TABLE IF EXISTS mv_dst;
DROP TABLE IF EXISTS mv_trigger;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS src_trigger;
DROP TABLE IF EXISTS src SYNC;

CREATE TABLE src (id UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/src', 'r1') ORDER BY id;
CREATE TABLE src_trigger (id UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW mv_trigger TO src_trigger AS SELECT id FROM src;
CREATE TABLE dst (id UInt64) ENGINE = Memory;
CREATE MATERIALIZED VIEW mv_dst TO dst AS SELECT s.id AS id FROM src_trigger AS q INNER JOIN src AS s ON s.id = q.id;

SET wait_for_part_commit_in_dependent_materialized_views = 1,
    parallel_view_processing = 1, max_threads = 4, max_insert_threads = 1,
    use_strict_insert_block_limits = 1,
    min_insert_block_size_rows_for_materialized_views = 1,
    min_insert_block_size_bytes_for_materialized_views = 0;

-- Every row is a block of its own, and the blocks come one after another.
INSERT INTO src SELECT number + sleepEachRow(0.1) FROM numbers(6)
SETTINGS max_block_size = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0;

SELECT count() FROM src;
SELECT count(), sum(id) FROM dst;

DROP TABLE mv_dst;
DROP TABLE mv_trigger;
DROP TABLE dst;
DROP TABLE src_trigger;
DROP TABLE src SYNC;
