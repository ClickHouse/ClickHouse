-- Tags: no-fasttest
-- Tag no-fasttest: depends on libstemmer_c

-- Snowball keeps the length of a word and the offsets inside it as `int`,
-- so `stem` accepts words of at most 64 MiB and throws an exception for longer ones.

SET allow_experimental_nlp_functions = 1;

SELECT '-- A long word below the limit.';
SELECT length(stem('en', repeat(repeat('a', 1024), 1024)));

-- The query below uses the stemmer for Hindi, because it only looks at the end of a word,
-- and it selects the length instead of the result. So if the length of a word is not checked,
-- it fails quickly instead of stemming and printing a word of 64 MiB, which is very slow under sanitizers.

SELECT '-- One byte longer than the limit.';
SELECT length(stem('hindi', concat(repeat(repeat('a', 1024), 65536), 'a'))); -- { serverError TOO_LARGE_STRING_SIZE }
