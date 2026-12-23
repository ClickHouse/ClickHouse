-- An `ALTER` of an `ALIAS` column used only in the `preprocessor` of an existing `bloom_sliced` index must not
-- change the transform of the index: the existing parts were built with the old one and would not be rebuilt.
-- The index definition stores the expanded transform, so the index keeps using it.
-- An unrelated `ALTER` of a table that already has a `bloom_sliced` index must keep working
-- when `allow_experimental_bloom_sliced_index` is disabled, and so must rebuilding the existing index.

DROP TABLE IF EXISTS bloom_sliced_alter_alias;

SET allow_experimental_bloom_sliced_index = 1;

CREATE TABLE bloom_sliced_alter_alias
(
    id UInt64,
    s String,
    t String ALIAS lower(s),
    INDEX idx s TYPE bloom_sliced(tokenizer = ngrams(3), preprocessor = t)
)
ENGINE = MergeTree ORDER BY id;

INSERT INTO bloom_sliced_alter_alias (id, s) VALUES (1, 'Hello World'), (2, 'Something Else');

ALTER TABLE bloom_sliced_alter_alias MODIFY COLUMN t String ALIAS substring(s, 2, 3);
SELECT position(create_table_query, 'preprocessor = lower(s)') > 0 FROM system.tables WHERE database = currentDatabase() AND name = 'bloom_sliced_alter_alias';
SELECT id FROM bloom_sliced_alter_alias WHERE s LIKE '%World%' ORDER BY id;

-- Unrelated alterations still work, including of other `ALIAS` columns.
ALTER TABLE bloom_sliced_alter_alias ADD COLUMN u String ALIAS upper(s);
ALTER TABLE bloom_sliced_alter_alias MODIFY COLUMN u String ALIAS concat(s, '!');

SET allow_experimental_bloom_sliced_index = 0;
ALTER TABLE bloom_sliced_alter_alias ADD COLUMN x UInt8;
ALTER TABLE bloom_sliced_alter_alias ADD INDEX idx2 s TYPE bloom_sliced(tokenizer = ngrams(3)); -- { serverError SUPPORT_IS_DISABLED }
ALTER TABLE bloom_sliced_alter_alias MATERIALIZE INDEX idx SETTINGS mutations_sync = 2;

SELECT id FROM bloom_sliced_alter_alias WHERE s LIKE '%World%' ORDER BY id;

-- The documented way to change the transform: drop the index, alter, add it again.
SET allow_experimental_bloom_sliced_index = 1;
ALTER TABLE bloom_sliced_alter_alias DROP INDEX idx;
ALTER TABLE bloom_sliced_alter_alias MODIFY COLUMN t String ALIAS substring(s, 2, 3);
ALTER TABLE bloom_sliced_alter_alias ADD INDEX idx s TYPE bloom_sliced(tokenizer = ngrams(3), preprocessor = t);
ALTER TABLE bloom_sliced_alter_alias MATERIALIZE INDEX idx SETTINGS mutations_sync = 2;

SELECT id FROM bloom_sliced_alter_alias WHERE s LIKE '%World%' ORDER BY id;

DROP TABLE bloom_sliced_alter_alias;
