-- Tags: no-fasttest

-- Tests vector search with setting 'hnsw_candidate_list_size_for_search'

SET use_skip_indexes_for_top_k = 0;
SET use_top_k_dynamic_filtering = 0;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab(id Int32, vec Array(Float32), INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 2)) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 8192;

-- Generate random values but with a fixed seed (conceptually), so that the data is deterministic.
-- Unfortunately, no random functions in ClickHouse accepts a seed. Instead, abuse the numbers table + hash functions to provide
-- deterministic randomness.
INSERT INTO tab SELECT number, [sipHash64(number)/18446744073709551615, wyHash64(number)/18446744073709551615] FROM numbers(10000); -- 18446744073709551615 is the biggest UInt64

-- hnsw_candidate_list_size_for_search = 0 is illegal
WITH [0.5, 0.5] AS reference_vec
SELECT id, vec, L2Distance(vec, reference_vec)
FROM tab
ORDER BY L2Distance(vec, reference_vec)
LIMIT 3
SETTINGS hnsw_candidate_list_size_for_search = 0; -- { serverError INVALID_SETTING_VALUE }

-- The index is approximate and built by several threads, so the matches of two candidate list sizes can be the same.
-- Compare how many graph nodes the searches visit instead.
SELECT id FROM tab ORDER BY L2Distance(vec, [0.5, 0.5]) LIMIT 1
SETTINGS log_comment = '02354_vector_search_expansion_search_default' FORMAT Null;

SELECT id FROM tab ORDER BY L2Distance(vec, [0.5, 0.5]) LIMIT 1
SETTINGS hnsw_candidate_list_size_for_search = 1, log_comment = '02354_vector_search_expansion_search_1' FORMAT Null;

SYSTEM FLUSH LOGS query_log;

SELECT
    sumIf(ProfileEvents['USearchSearchCount'], log_comment = '02354_vector_search_expansion_search_default') > 0,
    sumIf(ProfileEvents['USearchSearchCount'], log_comment = '02354_vector_search_expansion_search_1') > 0,
    sumIf(ProfileEvents['USearchSearchVisitedMembers'], log_comment = '02354_vector_search_expansion_search_1')
        < sumIf(ProfileEvents['USearchSearchVisitedMembers'], log_comment = '02354_vector_search_expansion_search_default')
FROM system.query_log
WHERE current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment IN ('02354_vector_search_expansion_search_default', '02354_vector_search_expansion_search_1');

DROP TABLE tab;
