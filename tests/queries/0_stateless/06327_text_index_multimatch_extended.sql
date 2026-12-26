-- Tags: no-fasttest, use-vectorscan

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    id UInt32,
    str String,
    INDEX idx(str) TYPE text(tokenizer = ngrams(3))
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO tab VALUES (1, 'audit DENIED'), (2, 'audit denied'), (3, 'request ok');

SET use_skip_indexes = 1;

SELECT arraySort(groupArray(id)) FROM tab WHERE multiMatchAny(str, ['(?ix)denied']);
SELECT arraySort(groupArray(id)) FROM tab WHERE multiMatchAny(str, ['(?i-x)denied']);
SELECT arraySort(groupArray(id)) FROM tab WHERE multiMatchAny(str, ['(?ix:denied)']);
SELECT arraySort(groupArray(id)) FROM tab WHERE multiMatchAny(str, ['(?xi)denied']);
SELECT arraySort(groupArray(id)) FROM tab WHERE multiMatchAny(str, ['den(?x: i e d)']);
SELECT arraySort(groupArray(id)) FROM tab WHERE multiMatchAny(str, ['den(?#comment)ied']);

-- The second pattern must also match rows outside the first pattern's granules.
SELECT arraySort(groupArray(id)) FROM tab WHERE multiMatchAny(str, ['request', '(?ix)denied']);

-- Vectorscan stops at the first NUL. Flags beyond it must not disable the index.
SELECT arraySort(groupArray(id)) FROM tab WHERE multiMatchAny(str, ['denied\0(?ix)'])
SETTINGS force_data_skipping_indices = 'idx';

-- An unindexable first pattern must not suppress validation of the rest.
SELECT count() FROM tab WHERE multiMatchAny(str, ['(?ix)denied', '(']); -- { serverError BAD_ARGUMENTS }

DROP TABLE tab;
