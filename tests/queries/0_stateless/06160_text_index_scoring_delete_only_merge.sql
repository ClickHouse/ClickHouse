-- A merge that only drops rows merges the source text indexes, except for an index with `scoring = 'bm25'`:
-- the sum of the document lengths of the surviving rows cannot be derived from the source indexes, so it is rebuilt.

-- The row numbers in the posting lists follow the physical order of the rows, which depends on the sorting key direction.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS tab;
DROP VIEW IF EXISTS expected_postings;

CREATE TABLE tab
(
    id UInt32,
    s String,
    INDEX idx_s(s) TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'bitpacking', scoring = 'bm25')
)
ENGINE = MergeTree
ORDER BY id
SETTINGS allow_experimental_text_index_scoring = 1, merge_text_indexes_and_projections_on_delete_only_merges = 1;

-- `a`: every row, 1-3 times; `b`: every 7th row; `c`: 10 rows, raw postings; `d`: 3 rows, embedded postings; `u<n>`: a token per row.
INSERT INTO tab SELECT number, concat(repeat('a ', number % 3 + 1), if(number % 7 = 0, 'b ', ''), if(number < 10, 'c x c ', ''), if(number < 3, 'd d ', ''), 'u', toString(number)) FROM numbers(1000);
INSERT INTO tab SELECT 1000 + number, concat('b a ', if(number < 2, 'd ', ''), 'v', toString(number)) FROM numbers(500);

DELETE FROM tab WHERE id % 3 = 1 OR id IN (0, 1000) SETTINGS lightweight_deletes_sync = 2;
OPTIMIZE TABLE tab FINAL SETTINGS optimize_throw_if_noop = 1;

SELECT count(), uniqExact(_part) FROM tab;

-- The merge that dropped the rows produced the remaining part. A background merge of the inserted parts may precede it.
SYSTEM FLUSH LOGS part_log;
SELECT ProfileEvents['RebuiltTextIndexes'], ProfileEvents['MergedTextIndexes']
FROM system.part_log
WHERE database = currentDatabase() AND table = 'tab' AND event_type = 'MergeParts' AND part_name = (SELECT any(_part) FROM tab);

CREATE VIEW expected_postings AS
SELECT _part AS part_name, token, toUInt32(_part_offset) AS row_id, toUInt32(countEqual(t, token)) AS weight
FROM
(
    SELECT _part, _part_offset, tokens(s, 'splitByNonAlpha') AS t, arrayJoin(arrayDistinct(t)) AS token
    FROM tab
);

SELECT count() FROM expected_postings;
SELECT count() FROM (SELECT part_name, token, row_id, weight FROM mergeTreeTextIndex(currentDatabase(), tab, idx_s) EXCEPT SELECT * FROM expected_postings);
SELECT count() FROM (SELECT * FROM expected_postings EXCEPT SELECT part_name, token, row_id, weight FROM mergeTreeTextIndex(currentDatabase(), tab, idx_s));
SELECT token, count(), sum(weight) FROM mergeTreeTextIndex(currentDatabase(), tab, idx_s) WHERE token IN ('a', 'b', 'c', 'd') GROUP BY token ORDER BY token;

DROP VIEW expected_postings;
DROP TABLE tab;
