-- `bm25()` in the materialize posting list apply mode: the match column of a scoring predicate
-- is filled only from the scoring cursors, not again from the postings folded by the index analysis.

SET enable_analyzer = 1;
SET allow_experimental_bm25_scoring = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_skip_indexes_on_data_read = 1;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt32,
    body String,
    INDEX idx_body(body) TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'bitpacking', scoring = 'bm25') GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 4, allow_experimental_text_index_scoring = 1;

INSERT INTO tab VALUES
    (1, 'raft consensus raft log'),
    (2, 'consensus protocol basics'),
    (3, 'paxos consensus paxos'),
    (4, 'log replication stream raft'),
    (5, 'raft leader election'),
    (6, 'kv store engine'),
    (7, 'distributed consensus raft'),
    (8, 'stream processing'),
    (9, 'query planner'),
    (10, 'vector search quorum');

SELECT 'hasToken';
SELECT id, round(bm25(), 3) FROM tab WHERE hasToken(body, 'raft') ORDER BY id
SETTINGS text_index_posting_list_apply_mode = 'materialize';

SELECT 'hasAnyTokens';
SELECT id, round(bm25(), 3) FROM tab WHERE hasAnyTokens(body, ['consensus', 'raft']) ORDER BY id
SETTINGS text_index_posting_list_apply_mode = 'materialize';

SELECT 'hasAllTokens';
SELECT id, round(bm25(), 3) FROM tab WHERE hasAllTokens(body, ['consensus', 'raft']) ORDER BY id
SETTINGS text_index_posting_list_apply_mode = 'materialize';

SELECT 'OR of hasToken';
SELECT id, round(bm25(), 3) FROM tab WHERE hasToken(body, 'raft') OR hasToken(body, 'consensus') ORDER BY id
SETTINGS text_index_posting_list_apply_mode = 'materialize';

DROP TABLE tab;
