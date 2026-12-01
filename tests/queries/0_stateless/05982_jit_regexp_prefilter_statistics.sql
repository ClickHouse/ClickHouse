-- The JIT path of regular expression functions decides on the first rows of a query whether to search for the substring
-- that every match contains, and keeps the decision for the next blocks. Blocks of 100 rows are smaller than the rows the
-- decision needs, so it is made across blocks. The results must be the same as with RE2 whichever way it goes.

SET min_count_to_compile_regular_expression = 0, max_block_size = 100, max_threads = 1;

DROP TABLE IF EXISTS t_prefilter_statistics;

-- In `dense_first`, the first 2000 rows contain the substring `abc` and the search is switched off, while the rows after
-- them contain it rarely. In `dense_last`, it is the other way around.
CREATE TABLE t_prefilter_statistics (id UInt32, dense_first String, dense_last String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_prefilter_statistics
    WITH
        concat('abc', toString(number % 10), ' x') AS dense,
        if(number % 97 = 0, concat('q aBc', toString(number % 10)), concat('q ab c', toString(number))) AS sparse
    SELECT number, if(number < 2000, dense, sparse), if(number >= 18000, dense, sparse)
    FROM numbers(20000);

SELECT
    sum(match(dense_first, 'abc[0-9]')),
    sum(matchCaseInsensitive(dense_first, 'ABC[0-9]')),
    sum(fullMatch(dense_first, 'abc[0-9] x')),
    sum(cityHash64(extract(dense_first, 'abc([0-9])'))),
    sum(cityHash64(extractAll(dense_first, 'abc([0-9])'))),
    sum(cityHash64(replaceRegexpAll(dense_first, 'abc([0-9])', '<\\1>'))),
    sum(cityHash64(replaceRegexpOne(dense_first, 'abc[0-9]', 'N'))),
    sum(cityHash64(replaceRegexpAll(dense_first, '[0-9]', 'N')))
FROM t_prefilter_statistics SETTINGS compile_regular_expressions = 1;

SELECT
    sum(match(dense_first, 'abc[0-9]')),
    sum(matchCaseInsensitive(dense_first, 'ABC[0-9]')),
    sum(fullMatch(dense_first, 'abc[0-9] x')),
    sum(cityHash64(extract(dense_first, 'abc([0-9])'))),
    sum(cityHash64(extractAll(dense_first, 'abc([0-9])'))),
    sum(cityHash64(replaceRegexpAll(dense_first, 'abc([0-9])', '<\\1>'))),
    sum(cityHash64(replaceRegexpOne(dense_first, 'abc[0-9]', 'N'))),
    sum(cityHash64(replaceRegexpAll(dense_first, '[0-9]', 'N')))
FROM t_prefilter_statistics SETTINGS compile_regular_expressions = 0;

SELECT
    sum(match(dense_last, 'abc[0-9]')),
    sum(matchCaseInsensitive(dense_last, 'ABC[0-9]')),
    sum(fullMatch(dense_last, 'abc[0-9] x')),
    sum(cityHash64(extract(dense_last, 'abc([0-9])'))),
    sum(cityHash64(extractAll(dense_last, 'abc([0-9])'))),
    sum(cityHash64(replaceRegexpAll(dense_last, 'abc([0-9])', '<\\1>'))),
    sum(cityHash64(replaceRegexpOne(dense_last, 'abc[0-9]', 'N'))),
    sum(cityHash64(replaceRegexpAll(dense_last, '[0-9]', 'N')))
FROM t_prefilter_statistics SETTINGS compile_regular_expressions = 1;

SELECT
    sum(match(dense_last, 'abc[0-9]')),
    sum(matchCaseInsensitive(dense_last, 'ABC[0-9]')),
    sum(fullMatch(dense_last, 'abc[0-9] x')),
    sum(cityHash64(extract(dense_last, 'abc([0-9])'))),
    sum(cityHash64(extractAll(dense_last, 'abc([0-9])'))),
    sum(cityHash64(replaceRegexpAll(dense_last, 'abc([0-9])', '<\\1>'))),
    sum(cityHash64(replaceRegexpOne(dense_last, 'abc[0-9]', 'N'))),
    sum(cityHash64(replaceRegexpAll(dense_last, '[0-9]', 'N')))
FROM t_prefilter_statistics SETTINGS compile_regular_expressions = 0;

DROP TABLE t_prefilter_statistics;
