-- Tags: no-fasttest, no-ordinary-database, no-shared-merge-tree
-- no-fasttest: the vector similarity index (USearch) is not built in the fast test.
-- no-ordinary-database: UNIQUE KEY tables are not supported there.
-- no-shared-merge-tree: MODIFY ENGINE is not supported for Replicated/Shared MergeTree yet.

-- MODIFY ENGINE refuses the targets that CREATE TABLE refuses for a UNIQUE KEY or a vector similarity index.
-- The next load does not check them, so it would otherwise install the combination.

SET allow_experimental_alter_modify_engine = 1;
SET enable_unique_key = 1;

DROP TABLE IF EXISTS t_modify_engine_uk;
CREATE TABLE t_modify_engine_uk (k UInt64, id UInt64, v UInt64) ENGINE = MergeTree ORDER BY k UNIQUE KEY id;
ALTER TABLE t_modify_engine_uk MODIFY ENGINE = ReplacingMergeTree(v); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_engine_uk MODIFY ENGINE = SummingMergeTree; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_engine_uk MODIFY ENGINE = MergeTree;
DETACH TABLE t_modify_engine_uk;
ATTACH TABLE t_modify_engine_uk;
SELECT 'uk', engine, unique_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_engine_uk';
DROP TABLE t_modify_engine_uk;

DROP TABLE IF EXISTS t_modify_engine_vec;
CREATE TABLE t_modify_engine_vec
(
    id UInt64,
    vec Array(Float32),
    INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 2)
)
ENGINE = MergeTree ORDER BY id;

-- An existing index.
ALTER TABLE t_modify_engine_vec MODIFY ENGINE = ReplacingMergeTree; -- { serverError SUPPORT_IS_DISABLED }
-- Two statements: a Replicated database refuses MODIFY ENGINE and MODIFY SETTING in one ALTER.
ALTER TABLE t_modify_engine_vec MODIFY SETTING allow_vector_similarity_index_in_specialized_merge_tree = 1;
ALTER TABLE t_modify_engine_vec MODIFY ENGINE = ReplacingMergeTree;
-- The setting cannot be dropped while the engine change is pending.
ALTER TABLE t_modify_engine_vec RESET SETTING allow_vector_similarity_index_in_specialized_merge_tree; -- { serverError SUPPORT_IS_DISABLED }
DETACH TABLE t_modify_engine_vec;
ATTACH TABLE t_modify_engine_vec;
SELECT 'vec', engine FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_engine_vec';
DROP TABLE t_modify_engine_vec;

DROP TABLE IF EXISTS t_modify_engine_vec;
CREATE TABLE t_modify_engine_vec (id UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY id;

-- An index added in the same ALTER, and one added while the engine change is pending.
ALTER TABLE t_modify_engine_vec ADD INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 2), MODIFY ENGINE = ReplacingMergeTree; -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE t_modify_engine_vec MODIFY ENGINE = ReplacingMergeTree;
ALTER TABLE t_modify_engine_vec ADD INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 2); -- { serverError SUPPORT_IS_DISABLED }
SELECT 'vec', count() FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_modify_engine_vec';
DROP TABLE t_modify_engine_vec;
