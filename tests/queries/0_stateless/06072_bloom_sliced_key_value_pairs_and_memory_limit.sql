-- The `keyValuePairs` tokenizer tokenizes only `Map` values, so it is rejected at `CREATE`.
-- The bitmap buffers of the index are allocated through the throwing memory tracker, so a wide index respects the query memory limit.

SET allow_experimental_bloom_sliced_index = 1;

DROP TABLE IF EXISTS tab_kv;
CREATE TABLE tab_kv (s String, INDEX idx s TYPE bloom_sliced(tokenizer = keyValuePairs)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }

DROP TABLE IF EXISTS tab_wide;
CREATE TABLE tab_wide
(
    s String,
    INDEX idx s TYPE bloom_sliced(tokenizer = splitByNonAlpha, bits = 1048576, hashes = 1, min_hashes = 1)
)
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO tab_wide SELECT 'hello' SETTINGS max_memory_usage = 10000000, max_untracked_memory = 1; -- { serverError MEMORY_LIMIT_EXCEEDED }
SELECT count() FROM tab_wide;

DROP TABLE tab_wide;
