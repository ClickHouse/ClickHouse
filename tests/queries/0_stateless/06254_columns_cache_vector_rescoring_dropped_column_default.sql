-- Tags: no-fasttest, no-random-merge-tree-settings, no-parallel-replicas
-- Tag no-fasttest: the vector similarity index (USearch) is not built in the fast test.
-- Tag no-random-merge-tree-settings: the test needs the exact index_granularity it creates the table with.
-- Tag no-parallel-replicas: the rescoring read must happen on this server's reader.

-- A column dropped by a pending mutation is not read from the part; its default expression is
-- evaluated afterwards from the other columns of all the rows read. A vector search with rescoring
-- must not let the columns cache substitute the values of the rows that are not candidates, or the
-- default expression sees values that never existed in the part.

SET max_threads = 1, use_columns_cache = 1, enable_reads_from_columns_cache = 1, enable_writes_to_columns_cache = 1,
    use_skip_indexes_on_data_read = 0, query_plan_optimize_lazy_materialization = 0;

DROP TABLE IF EXISTS cc_vector_default;

CREATE TABLE cc_vector_default
(
    k UInt64, s String, c UInt64, vec Array(Float32),
    INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 2) GRANULARITY 100000000
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, index_granularity = 8192, index_granularity_bytes = 10485760;

INSERT INTO cc_vector_default SELECT number, toString(number + 1), 0, [toFloat32(65536 - number), toFloat32(0)] FROM numbers(65536);

SYSTEM STOP MERGES cc_vector_default;
ALTER TABLE cc_vector_default DROP COLUMN c SETTINGS alter_sync = 0; -- The mutation stays pending: merges are stopped.
ALTER TABLE cc_vector_default ADD COLUMN c UInt64 DEFAULT toUInt64(s);

-- Fill the columns cache with `s`. The search is approximate, so only check that `c` is the default computed from `s`.
SELECT sum(cityHash64(s)) FROM cc_vector_default SETTINGS max_block_size = 65536, preferred_block_size_bytes = 0 FORMAT Null;

SELECT c = toUInt64(s) FROM cc_vector_default ORDER BY L2Distance(vec, [0., 0.]) LIMIT 1
SETTINGS vector_search_with_rescoring = 1, max_block_size = 8192, preferred_block_size_bytes = 0, use_columns_cache = 0;

SELECT c = toUInt64(s) FROM cc_vector_default ORDER BY L2Distance(vec, [0., 0.]) LIMIT 1
SETTINGS vector_search_with_rescoring = 1, max_block_size = 8192, preferred_block_size_bytes = 0, enable_writes_to_columns_cache = 0;

DROP TABLE cc_vector_default;
