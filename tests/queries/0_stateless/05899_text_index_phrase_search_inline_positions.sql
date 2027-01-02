-- With positions, a token keeps its first five occurrences inline in the index builder and moves to the heap on the sixth.
-- The posting lists and positions must match the rows on both sides of that limit.

-- Disable force_primary_key_reverse_order: Test output depends on the physical sort order or on index analysis of an ascending key
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS tab;
DROP VIEW IF EXISTS expected_postings;

CREATE TABLE tab
(
    id UInt32,
    s String,
    INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', support_phrase_search = 1)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1;

-- `once`: 1 occurrence; `five`: 5 rows; `six`: 6 rows; `rep5`: 5 occurrences in 3 rows;
-- `rep6`: 6 occurrences in 2 rows (the sixth is an in-row repeat); `row7`: 7 occurrences in one row.
INSERT INTO tab VALUES
    (0, 'once five six rep5 rep5 rep6 rep6 rep6'),
    (1, 'five six rep5 rep5 rep6 rep6 rep6'),
    (2, 'five six rep5'),
    (3, 'five six row7 row7 row7 row7 row7 row7 row7'),
    (4, 'five six'),
    (5, 'six');

CREATE VIEW expected_postings AS
SELECT token, toUInt32(_part_offset) AS row_id, token_positions AS positions
FROM
(
    SELECT _part_offset, tokens(s, 'splitByNonAlpha') AS t, arrayJoin(arrayDistinct(t)) AS token,
        arrayMap(i -> toUInt32(i - 1), arrayFilter(i -> t[i] = token, arrayEnumerate(t))) AS token_positions
    FROM tab
);

SELECT token, row_id, positions FROM mergeTreeTextIndex(currentDatabase(), tab, idx) ORDER BY token, row_id;

SELECT count() FROM (SELECT token, row_id, positions FROM mergeTreeTextIndex(currentDatabase(), tab, idx) EXCEPT ALL SELECT * FROM expected_postings);
SELECT count() FROM (SELECT * FROM expected_postings EXCEPT ALL SELECT token, row_id, positions FROM mergeTreeTextIndex(currentDatabase(), tab, idx));
SELECT sum(cardinality), (SELECT count() FROM expected_postings) FROM mergeTreeTextIndex(currentDatabase(), tab, idx);

DROP VIEW expected_postings;
DROP TABLE tab;

-- With BM25 scoring the weight of a row is the number of occurrences of the token in it, inline and after the move to the heap.
DROP TABLE IF EXISTS tab_scoring;

CREATE TABLE tab_scoring
(
    id UInt32,
    s String,
    INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'bitpacking', support_phrase_search = 1, scoring = 'bm25')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_phrase_search = 1, allow_experimental_text_index_scoring = 1;

INSERT INTO tab_scoring VALUES
    (0, 'once five six rep5 rep5 rep6 rep6 rep6'),
    (1, 'five six rep5 rep5 rep6 rep6 rep6'),
    (2, 'five six rep5'),
    (3, 'five six row7 row7 row7 row7 row7 row7 row7'),
    (4, 'five six'),
    (5, 'six');

SELECT token, row_id, weight, positions FROM mergeTreeTextIndex(currentDatabase(), tab_scoring, idx) WHERE token IN ('rep5', 'rep6', 'row7') ORDER BY token, row_id;
SELECT count() FROM mergeTreeTextIndex(currentDatabase(), tab_scoring, idx) WHERE weight != length(positions);

DROP TABLE tab_scoring;
