-- With a constant pattern, the results of the last few distinct haystacks are reused. A per-row pattern does not reuse
-- results, so it is the reference. The JIT-compiled matcher does not reuse results either, so it is kept out of the way.
SET min_count_to_compile_regular_expression = 1000000000;

-- Fewer distinct haystacks than cache entries, and more, so that entries are replaced. The haystacks have equal sizes.
SELECT countIf(replaceRegexpAll(h, '([a-z]+)([0-9]+)', '\\2:\\1') != replaceRegexpAll(h, materialize('([a-z]+)([0-9]+)'), '\\2:\\1'))
FROM (SELECT concat('ab', toString(if(number < 500, number % 3, number % 7)), 'cd') AS h FROM numbers(1000));

-- Empty haystacks, empty results and rows without a match.
SELECT countIf(replaceRegexpOne(h, '[a-z]+([0-9]+)', '') != replaceRegexpOne(h, materialize('[a-z]+([0-9]+)'), ''))
FROM (SELECT ['', 'ab12', 'ab12cd', 'xyz'][number % 4 + 1] AS h FROM numbers(1000));

-- `FixedString` has its own entry point.
SELECT countIf(replaceRegexpAll(toFixedString(h, 5), '([a-z]+)([0-9]+)', '\\2:\\1') != replaceRegexpAll(h, materialize('([a-z]+)([0-9]+)'), '\\2:\\1'))
FROM (SELECT concat('ab', toString(number % 3), 'cd') AS h FROM numbers(1000));

-- The values themselves.
SELECT replaceRegexpAll(concat('ab', toString(number % 2), 'cd'), '([a-z]+)([0-9]+)', '\\2:\\1') FROM numbers(4);
SELECT replaceRegexpOne(materialize(''), '^$', 'empty') FROM numbers(2);
