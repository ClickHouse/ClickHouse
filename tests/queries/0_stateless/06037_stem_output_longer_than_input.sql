-- Tags: no-fasttest
-- Tag no-fasttest: depends on libstemmer_c

-- A stemmer can return a word longer than the input, so the output column of `stem` can exceed the size of the input column.
-- The block sizes below make the output of one block overflow the allocation sized from the input.

SET allow_experimental_nlp_functions = 1;

SELECT '-- Turkish appends a 2-byte letter: a 3-byte word becomes a 5-byte word.';
SELECT stem('tr', 'uag');

SELECT '-- The output of a multi-block scan stays correct when it exceeds the input-sized estimate.';
SELECT countIf(s != 'uagı')
FROM (SELECT stem('tr', materialize('uag')) AS s FROM numbers(6800))
SETTINGS max_block_size = 1700;

SELECT '-- Turkish also substitutes a 1-byte letter with a 2-byte letter: a 3-byte word becomes a 4-byte word.';
SELECT stem('tr', 'aac');

SELECT '-- Serbian transliterates Cyrillic to Latin, a different mechanism: an 8-byte word becomes a 12-byte word.';
SELECT stem('sr', 'џџџџ');

SELECT '-- The same holds for Serbian over a multi-block scan.';
SELECT countIf(s != 'dždždždž')
FROM (SELECT stem('sr', materialize('џџџџ')) AS s FROM numbers(4000))
SETTINGS max_block_size = 1000;
