-- Tags: no-fasttest
-- Tag no-fasttest: depends on libstemmer_c

-- Snowball keeps the length of a word and the offsets inside it as `int`,
-- so `stem` accepts words of at most 64 MiB and throws an exception for longer ones.

SELECT '-- A long word below the limit.';
SELECT length(stem(repeat(repeat('a', 1024), 1024), 'en'));

-- The queries below use the stemmer for Hindi, because it only looks at the end of a word,
-- and they select the length instead of the result. So if the length of a word is not checked,
-- they fail quickly instead of stemming and printing words of 64 MiB, which is very slow under sanitizers.

SELECT '-- One byte longer than the limit.';
SELECT length(stem(concat(repeat(repeat('a', 1024), 65536), 'a'), 'hindi')); -- { serverError TOO_LARGE_STRING_SIZE }

SELECT '-- In an array.';
SELECT length(stem(['word', concat(repeat(repeat('a', 1024), 65536), 'a')], 'hindi')); -- { serverError TOO_LARGE_STRING_SIZE }

SELECT '-- In an array of Nullable.';
SELECT length(stem([NULL, concat(repeat(repeat('a', 1024), 65536), 'a')], 'hindi')); -- { serverError TOO_LARGE_STRING_SIZE }
