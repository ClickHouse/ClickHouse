-- `bm25` is rejected while a part has pending lightweight updates or rows deleted by a lightweight `DELETE`,
-- because the statistics stored in the text index would be stale. Once the patches and the deleted rows are
-- applied, the scores match those of a table that holds the resulting rows from the start.

SET enable_analyzer = 1;
SET allow_experimental_bm25_scoring = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_skip_indexes_on_data_read = 1;
SET enable_lightweight_update = 1;
SET mutations_sync = 2;

DROP TABLE IF EXISTS tab_bm25_patches;
DROP TABLE IF EXISTS tab_bm25_fresh;

-- `apply_patches_on_merge = 0`: a background merge must not apply a patch before the query that checks its rejection.
CREATE TABLE tab_bm25_patches
(
    id UInt32,
    body String,
    price UInt32,
    INDEX idx_body(body) TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'bitpacking', scoring = 'bm25') GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 4, allow_experimental_text_index_scoring = 1,
    enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0;

CREATE TABLE tab_bm25_fresh
(
    id UInt32,
    body String,
    price UInt32,
    INDEX idx_body(body) TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'bitpacking', scoring = 'bm25') GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 4, allow_experimental_text_index_scoring = 1;

INSERT INTO tab_bm25_patches VALUES
    (1, 'raft consensus raft log', 10),
    (2, 'consensus protocol basics', 20),
    (3, 'paxos consensus paxos overview', 30),
    (4, 'raft raft raft quorum', 40),
    (5, 'raft leader election term log', 50),
    (6, 'kv store engine internals', 60);

-- The rows of `tab_bm25_patches` after the `DELETE` below.
INSERT INTO tab_bm25_fresh VALUES
    (1, 'raft consensus raft log', 10),
    (2, 'consensus protocol basics', 20),
    (3, 'paxos consensus paxos overview', 30),
    (5, 'raft leader election term log', 50),
    (6, 'kv store engine internals', 60);

SELECT '-- lightweight DELETE written as a patch: scoring is rejected';
DELETE FROM tab_bm25_patches WHERE id = 4 SETTINGS lightweight_delete_mode = 'lightweight_update_force';
SELECT id, bm25() > 0 FROM tab_bm25_patches WHERE hasToken(body, 'raft') ORDER BY id; -- { serverError BAD_ARGUMENTS }

SELECT '-- after APPLY PATCHES the part has a deleted-rows mask: scoring is still rejected';
ALTER TABLE tab_bm25_patches APPLY PATCHES;
SELECT id, bm25() > 0 FROM tab_bm25_patches WHERE hasToken(body, 'raft') ORDER BY id; -- { serverError BAD_ARGUMENTS }

SELECT '-- after OPTIMIZE TABLE ... FINAL, scoring matches the fresh statistics';
OPTIMIZE TABLE tab_bm25_patches FINAL;
SELECT
    patched.id,
    if(abs(patched.score - fresh.score) <= 1e-4, 'OK', format('MISMATCH {} vs {}', patched.score, fresh.score))
FROM
(
    SELECT id, bm25() AS score FROM tab_bm25_patches WHERE hasToken(body, 'raft')
) AS patched
INNER JOIN
(
    SELECT id, bm25() AS score FROM tab_bm25_fresh WHERE hasToken(body, 'raft')
) AS fresh ON patched.id = fresh.id
ORDER BY patched.id;

SELECT '-- lightweight UPDATE of another column: scoring is rejected';
UPDATE tab_bm25_patches SET price = 0 WHERE id = 1;
SELECT id, bm25() > 0 FROM tab_bm25_patches WHERE hasToken(body, 'raft') ORDER BY id; -- { serverError BAD_ARGUMENTS }

SELECT '-- after APPLY PATCHES, scoring matches the fresh statistics';
ALTER TABLE tab_bm25_patches APPLY PATCHES;
SELECT
    patched.id,
    if(abs(patched.score - fresh.score) <= 1e-4, 'OK', format('MISMATCH {} vs {}', patched.score, fresh.score))
FROM
(
    SELECT id, bm25() AS score FROM tab_bm25_patches WHERE hasToken(body, 'raft')
) AS patched
INNER JOIN
(
    SELECT id, bm25() AS score FROM tab_bm25_fresh WHERE hasToken(body, 'raft')
) AS fresh ON patched.id = fresh.id
ORDER BY patched.id;

SELECT '-- lightweight UPDATE of the indexed column: scoring is rejected';
UPDATE tab_bm25_patches SET body = 'raft raft raft quorum' WHERE id = 2;
SELECT id, bm25() > 0 FROM tab_bm25_patches WHERE hasToken(body, 'raft') ORDER BY id; -- { serverError BAD_ARGUMENTS }

DROP TABLE tab_bm25_patches;
DROP TABLE tab_bm25_fresh;
