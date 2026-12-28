-- A mutation that drops rows writes a new part with a new granularity and rebuilds a text index with `scoring = 'bm25'`.
-- The doc lengths substream (`.dl`) of that index is written from the granularity of the new part, so the last granule
-- must have its actual number of rows by then, not the full granule it is counted as while rows are written.

SET mutations_sync = 2;
SET lightweight_deletes_sync = 2;

DROP TABLE IF EXISTS tab_wide;
DROP TABLE IF EXISTS tab_compact;

CREATE TABLE tab_wide
(
    id UInt32,
    body String,
    INDEX idx body TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'bitpacking', scoring = 'bm25')
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 4, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    allow_experimental_text_index_scoring = 1;

-- One granule that is only partly filled.
CREATE TABLE tab_compact
(
    id UInt32,
    body String,
    INDEX idx body TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'bitpacking', scoring = 'bm25')
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000,
    allow_experimental_text_index_scoring = 1;

INSERT INTO tab_wide SELECT number, 'raft log ' || repeat('entry ', number % 3) || toString(number) FROM numbers(10);
INSERT INTO tab_compact SELECT number, 'raft log ' || repeat('entry ', number % 3) || toString(number) FROM numbers(10);

DELETE FROM tab_wide WHERE id = 3;
ALTER TABLE tab_wide APPLY DELETED MASK;
ALTER TABLE tab_wide DELETE WHERE id = 5;
ALTER TABLE tab_wide MODIFY TTL toDateTime('2000-01-01') + INTERVAL (id != 7) * 100 YEAR;

DELETE FROM tab_compact WHERE id = 3;
ALTER TABLE tab_compact APPLY DELETED MASK;
ALTER TABLE tab_compact DELETE WHERE id = 5;
ALTER TABLE tab_compact MODIFY TTL toDateTime('2000-01-01') + INTERVAL (id != 7) * 100 YEAR;

SELECT 'wide', count(), arraySort(groupArray(id)) FROM tab_wide;
SELECT 'compact', count(), arraySort(groupArray(id)) FROM tab_compact;

-- The rebuilt posting lists match the surviving rows.
SELECT 'wide', count() FROM
(
    SELECT token, row_id, weight FROM mergeTreeTextIndex(currentDatabase(), tab_wide, idx)
    EXCEPT
    SELECT token, toUInt32(_part_offset), toUInt32(countEqual(t, token))
    FROM (SELECT _part_offset, tokens(body, 'splitByNonAlpha') AS t, arrayJoin(arrayDistinct(t)) AS token FROM tab_wide)
);
SELECT 'compact', count() FROM
(
    SELECT token, row_id, weight FROM mergeTreeTextIndex(currentDatabase(), tab_compact, idx)
    EXCEPT
    SELECT token, toUInt32(_part_offset), toUInt32(countEqual(t, token))
    FROM (SELECT _part_offset, tokens(body, 'splitByNonAlpha') AS t, arrayJoin(arrayDistinct(t)) AS token FROM tab_compact)
);
SELECT 'wide', token, count(), sum(weight) FROM mergeTreeTextIndex(currentDatabase(), tab_wide, idx) WHERE token IN ('raft', 'entry') GROUP BY token ORDER BY token;
SELECT 'compact', token, count(), sum(weight) FROM mergeTreeTextIndex(currentDatabase(), tab_compact, idx) WHERE token IN ('raft', 'entry') GROUP BY token ORDER BY token;

-- A merge reads the doc lengths of the mutated part.
INSERT INTO tab_wide VALUES (100, 'raft entry');
INSERT INTO tab_compact VALUES (100, 'raft entry');
OPTIMIZE TABLE tab_wide FINAL;
OPTIMIZE TABLE tab_compact FINAL;
SELECT 'wide', count(), sum(hasToken(body, 'entry')) FROM tab_wide;
SELECT 'compact', count(), sum(hasToken(body, 'entry')) FROM tab_compact;

DROP TABLE tab_wide;
DROP TABLE tab_compact;
