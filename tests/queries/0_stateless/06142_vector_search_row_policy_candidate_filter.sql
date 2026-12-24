-- Tags: no-fasttest
-- Tag no-fasttest: the vector similarity index (USearch) is not built in the fast test.

-- Vector search under a row-level security policy.
--
-- The vector index reports the row offsets of the candidate rows, and the reader turns them into a
-- filter that is built at the full width of the granules it reads. A row policy is evaluated inside
-- the same reader chain, in a step that runs before the reader which applies the candidate filter, so
-- the block that reaches that reader has already lost the rows the policy hides. The candidate filter
-- must then be re-aligned to the surviving rows; if it were applied unchanged, the query would keep
-- rows at shifted offsets, i.e. return neighbours that are not the nearest ones.
--
-- Expected behaviour: docs/reference/engines/table-engines/mergetree-family/annindexes.mdx, section
-- "Post-filtering and Pre-filtering" - a filter that the vector index cannot evaluate is applied
-- after it (post-filtering), and `vector_search_index_fetch_multiplier` raises the number of
-- shortlisted candidates so that fewer than `LIMIT N` rows survive it less often. Here the multiplier
-- is large enough that every row of the table is shortlisted, so post-filtering is exact: the answer
-- must be the `LIMIT 5` true nearest neighbours among the rows the policy keeps, in distance order.
-- Both modes of `vector_search_with_rescoring` (ibid., "Rescoring") are checked, because the
-- candidate filter reaches the final reader in a different way in each of them.

SET enable_parallel_replicas = 0; -- randomized; the candidate row offsets come from local index analysis

DROP ROW POLICY IF EXISTS rp_06142 ON tab;
DROP TABLE IF EXISTS tab;

CREATE TABLE tab (id UInt32, attr UInt8, vec Array(Float32),
    INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 2))
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 8, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 0;

-- Four granules of eight rows. The distance to [0, 0] grows strictly with `id`, so the nearest
-- neighbours are the smallest surviving `id`s and there are no ties. `attr` is the row offset inside
-- the granule, which is what the policies below select on.
INSERT INTO tab SELECT number, number % 8, [toFloat32(number), toFloat32(number)] FROM numbers(32);

-- 1. A policy that hides one row in the middle of every granule. Most rows survive, so the policy
-- filter is carried along and applied only once the whole chain has been evaluated.

CREATE ROW POLICY rp_06142 ON tab FOR SELECT USING attr != 2 TO ALL;

SELECT 'middle row of each granule hidden, rows visible:', count() FROM tab;

SELECT 'no rescoring';
SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 5
    SETTINGS vector_search_with_rescoring = 0, vector_search_index_fetch_multiplier = 100;
SELECT 'rescoring';
SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 5
    SETTINGS vector_search_with_rescoring = 1, vector_search_index_fetch_multiplier = 100;
SELECT 'exact scan';
SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 5 SETTINGS use_skip_indexes = 0;

DROP ROW POLICY rp_06142 ON tab;

-- 2. A policy that hides most rows of every granule. Few rows survive, so the policy filter is
-- applied to the block right away, before the reader that applies the candidate filter runs.

CREATE ROW POLICY rp_06142 ON tab FOR SELECT USING attr IN (1, 3, 7) TO ALL;

SELECT 'three rows of each granule kept, rows visible:', count() FROM tab;

SELECT 'no rescoring';
SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 5
    SETTINGS vector_search_with_rescoring = 0, vector_search_index_fetch_multiplier = 100;
SELECT 'rescoring';
SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 5
    SETTINGS vector_search_with_rescoring = 1, vector_search_index_fetch_multiplier = 100;
SELECT 'exact scan';
SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 5 SETTINGS use_skip_indexes = 0;

DROP ROW POLICY rp_06142 ON tab;

-- 3. The control: a policy that hides a whole run of rows at the end of every granule. The reader
-- drops those rows by shortening the granules instead of by filtering, so no filter is left over and
-- the candidate filter arrives aligned with the block and needs no re-alignment. The answer must be
-- correct in this case too.

CREATE ROW POLICY rp_06142 ON tab FOR SELECT USING attr IN (0, 1, 2) TO ALL;

SELECT 'tail of each granule hidden, rows visible:', count() FROM tab;

SELECT 'no rescoring';
SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 5
    SETTINGS vector_search_with_rescoring = 0, vector_search_index_fetch_multiplier = 100;
SELECT 'rescoring';
SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 5
    SETTINGS vector_search_with_rescoring = 1, vector_search_index_fetch_multiplier = 100;
SELECT 'exact scan';
SELECT id FROM tab ORDER BY L2Distance(vec, [0., 0.]) LIMIT 5 SETTINGS use_skip_indexes = 0;

DROP ROW POLICY rp_06142 ON tab;
DROP TABLE tab;
