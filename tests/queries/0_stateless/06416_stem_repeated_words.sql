-- Tags: no-fasttest
-- Tag no-fasttest: depends on libstemmer_c

-- `stem` reuses the stem of an equal word from a previous row of the same block.
-- The dictionary of a `LowCardinality` column has no repeated words, so it gives the expected result.

SELECT '-- Repeated words';

SELECT stem(['running', 'runs', 'running', '', 'studies', '', 'runs', 'running'], 'en');
SELECT stem(arrayMap(x -> toFixedString(x, 10), ['running', 'runs', 'running', '', 'studies', '', 'runs', 'running']), 'en');

SELECT '-- NULL between equal words';

SELECT stem(arrayMap((x, i) -> if(i % 2 = 0, NULL, x), materialize(['running', 'running', 'running', 'runs', 'runs']), [1, 2, 3, 4, 5]), 'en');

SELECT '-- More distinct words than the function remembers';

SELECT count(), uniqExact(word) > 100000, countIf(stem(word, 'en') != stem(toLowCardinality(word), 'en'))
FROM (SELECT concat(char(97 + number % 26), toString(intHash32(number) % 100000), ['', 's', 'ing', 'ed', 'ness'][number % 5 + 1]) AS word FROM numbers(300000))
SETTINGS max_block_size = 200000;

SELECT count(), countIf(stem(word, 'en') != stem(toLowCardinality(word), 'en'))
FROM (SELECT toFixedString(concat(char(97 + number % 26), toString(intHash32(number) % 1000), ['', 's', 'ing', 'ed', 'ness'][number % 5 + 1]), 12) AS word FROM numbers(300000))
SETTINGS max_block_size = 200000;

SELECT '-- Repeated words of all lengths';

SELECT count(), countIf(stem(word, 'en') != stem(toLowCardinality(word), 'en')), countIf(stem(toFixedString(word, 70), 'en') != stem(word, 'en'))
FROM (SELECT concat(substring(repeat(lower(hex(sipHash64(number % 700))), 4), 1, number % 65), ['', 's', 'ing'][number % 3 + 1]) AS word FROM numbers(100000));

SELECT '-- Stems longer than words';

SELECT count(), countIf(stem(word, 'tr') != stem(toLowCardinality(word), 'tr')), sum(length(stem(word, 'tr'))) > sum(length(word))
FROM (SELECT ['uag', 'aac', 'uag', 'uagi'][number % 4 + 1] AS word FROM numbers(100000));

SELECT '-- A word with whitespace after repeated words';

SELECT stem(['running', 'running', 'running fast', 'running'], 'en'); -- { serverError BAD_ARGUMENTS }
