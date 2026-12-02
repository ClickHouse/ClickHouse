-- Tags: no-fasttest
-- Tag no-fasttest: depends on libstemmer_c

-- Snowball keeps the length of a word and the offsets inside it as `int`,
-- so `stem` accepts words of at most 64 MiB and throws an exception for longer ones.

SELECT '-- A long word below the limit.';
SELECT length(stem(repeat(repeat('a', 1024), 1024), 'en'));

SELECT '-- One byte longer than the limit.';
SELECT stem(concat(repeat(repeat('a', 1024), 65536), 'a'), 'en'); -- { serverError TOO_LARGE_STRING_SIZE }

SELECT '-- In an array.';
SELECT stem(['word', concat(repeat(repeat('a', 1024), 65536), 'a')], 'en'); -- { serverError TOO_LARGE_STRING_SIZE }

SELECT '-- In an array of Nullable.';
SELECT stem([NULL, concat(repeat(repeat('a', 1024), 65536), 'a')], 'en'); -- { serverError TOO_LARGE_STRING_SIZE }
