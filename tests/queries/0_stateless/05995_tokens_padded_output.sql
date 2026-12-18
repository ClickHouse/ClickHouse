SET max_block_size = 17;

-- Exercise every short-copy size and alignment, including the final token of a block.
WITH
    number % 65 AS n,
    intDiv(number, 65) AS phase,
    repeat('a', n) AS a,
    concat(repeat('_', phase), a, ',', repeat('B', 17), ',', 'é') AS s,
    arrayFilter(x -> notEmpty(x), [a, repeat('B', 17), 'é']) AS expected
SELECT count(), countIf(tokens(s) != expected)
FROM numbers(2080);

WITH
    number % 65 AS n,
    intDiv(number, 65) AS phase,
    repeat('a', n) AS a,
    toFixedString(concat(repeat('_', phase), a, ',', repeat('B', 17), ',', 'é'), 128) AS s,
    arrayFilter(x -> notEmpty(x), [a, repeat('B', 17), 'é']) AS expected
SELECT count(), countIf(tokens(s) != expected)
FROM numbers(2080);

SELECT tokens(materialize('')) = [];
SELECT tokens(concat(unhex('0080FF'), '_', unhex('FE'), ' ', repeat('x', 16)))
    = [unhex('80FF'), unhex('FE'), repeat('x', 16)];
SELECT tokens(concat(repeat('a', 15), '|', repeat('b', 16), '|', repeat('c', 17)), 'splitByString', ['|'])
    = [repeat('a', 15), repeat('b', 16), repeat('c', 17)];
SELECT tokens(materialize('a,bb;ccc'), 'splitByRegexp', '[,;]') = ['a', 'bb', 'ccc'];
SELECT tokens(materialize('abc'), 'ngrams', 1) = ['a', 'b', 'c'];
SELECT countIf(tokens(repeat('a', number), 'array') != if(number = 0, [], [repeat('a', number)])) FROM numbers(65);
SELECT tokensForLikePattern(materialize('abc def')) = ['abc', 'def'];
SELECT tokens(CAST(NULL AS Nullable(String))) = [];
