-- `LIKE` keeps an unknown backslash escape (like `\b`) literally, while the tokenizer drops the backslash.
-- The `bloom_sliced` index must not prune rows matching such patterns.

SET allow_experimental_bloom_sliced_index = 1;

DROP TABLE IF EXISTS t_bloom_sliced_backslash;
CREATE TABLE t_bloom_sliced_backslash
(
    s String,
    INDEX idx s TYPE bloom_sliced(tokenizer = ngrams(3))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_bloom_sliced_backslash SELECT concat('a', char(92), 'bc');

SELECT count() FROM t_bloom_sliced_backslash WHERE s LIKE concat('%a', char(92), 'bc%');
SELECT count() FROM t_bloom_sliced_backslash WHERE s LIKE concat('%a', char(92), 'bc%') SETTINGS use_skip_indexes = 0;

DROP TABLE t_bloom_sliced_backslash;

DROP TABLE IF EXISTS t_bloom_sliced_backslash_lower;
CREATE TABLE t_bloom_sliced_backslash_lower
(
    s String,
    INDEX idx s TYPE bloom_sliced(tokenizer = ngrams(3), preprocessor = lower(s))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_bloom_sliced_backslash_lower SELECT concat('A', char(92), 'Bc');

SELECT count() FROM t_bloom_sliced_backslash_lower WHERE s ILIKE concat('%a', char(92), 'bc%');
SELECT count() FROM t_bloom_sliced_backslash_lower WHERE s LIKE concat('%A', char(92), 'Bc%');

DROP TABLE t_bloom_sliced_backslash_lower;

DROP TABLE IF EXISTS t_bloom_sliced_backslash_lossy;
CREATE TABLE t_bloom_sliced_backslash_lossy
(
    s String,
    INDEX idx s TYPE bloom_sliced(tokenizer = ngrams(3), preprocessor = substring(s, 1, 100))
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_bloom_sliced_backslash_lossy SELECT concat('a', char(92), 'bc');

SELECT count() FROM t_bloom_sliced_backslash_lossy WHERE s LIKE concat('%a', char(92), 'bc%');

DROP TABLE t_bloom_sliced_backslash_lossy;
