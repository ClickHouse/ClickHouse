-- With a constant pattern, the results of the last few distinct haystacks are reused. A per-row pattern does not reuse
-- results, so it is the reference. The JIT-compiled matcher does not reuse results either, so it is kept out of the way.
SET compile_regular_expressions = 0;

-- Fewer distinct haystacks than cache entries, then runs of more, so that replaced entries are reused. The haystacks have equal sizes.
SELECT countIf(replaceRegexpAll(h, '([a-z]+)([0-9]+)', '\\2:\\1') != replaceRegexpAll(h, materialize('([a-z]+)([0-9]+)'), '\\2:\\1'))
FROM (SELECT concat('ab', toString(if(number < 500, number % 3, intDiv(number, 3) % 7)), 'cd') AS h FROM numbers(1000));

-- Empty haystacks, empty results and rows without a match.
SELECT countIf(replaceRegexpOne(h, '[a-z]+([0-9]+)', '') != replaceRegexpOne(h, materialize('[a-z]+([0-9]+)'), ''))
FROM (SELECT ['', 'ab12', 'ab12cd', 'xyz'][number % 4 + 1] AS h FROM numbers(1000));

-- Results much longer than the haystacks, so that the result column is reallocated while cached results are copied from it.
SELECT countIf(replaceRegexpOne(h, '[0-9]+', repeat('\\0', 100)) != replaceRegexpOne(h, materialize('[0-9]+'), repeat('\\0', 100)))
FROM (SELECT concat('ab', toString(number % 3)) AS h FROM numbers(1000));

-- `FixedString` has its own entry point.
SELECT countIf(replaceRegexpAll(toFixedString(h, 5), '([a-z]+)([0-9]+)', '\\2:\\1') != replaceRegexpAll(h, materialize('([a-z]+)([0-9]+)'), '\\2:\\1'))
FROM (SELECT concat('ab', toString(number % 3), 'cd') AS h FROM numbers(1000));

-- An empty haystack must not match an unused cache entry.
SELECT replaceRegexpOne(materialize(''), '^$', 'empty') FROM numbers(2);
