-- Tags: no-fasttest, use-vectorscan
-- no-fasttest: needs Vectorscan for `multiMatchAny`

-- A `LIKE` chain whose regexps Vectorscan does not compile, whatever `max_hyperscan_regexp_length` is, is kept as
-- written: a regexp longer than 16000 bytes, or a long run of `_` (`.`).
SELECT 'long', count() FROM (SELECT arrayJoin(['a', 'cat', concat(repeat('b', 16000), 'x')]) AS s)
WHERE s LIKE concat(repeat('b', 16000), '%') OR s LIKE 'c%'
SETTINGS optimize_or_like_chain = 1, optimize_or_like_chain_min_patterns = 1, allow_hyperscan = 1;

SELECT 'underscores', count() FROM (SELECT arrayJoin(['a', 'cat', repeat('z', 3000)]) AS s)
WHERE s LIKE concat(repeat('_', 3000), '%') OR s LIKE 'c%'
SETTINGS optimize_or_like_chain = 1, optimize_or_like_chain_min_patterns = 1, allow_hyperscan = 1;

-- `multiMatchAny` itself still rejects the set the first chain was kept for.
SELECT multiMatchAny(materialize('a'), [concat('^', repeat('b', 16000)), '^c']) SETTINGS allow_hyperscan = 1; -- { serverError BAD_ARGUMENTS }

-- A 16000-byte regexp compiles, so that chain is still rewritten.
SELECT 'longest rewritten', count() FROM (EXPLAIN QUERY TREE
    SELECT count() FROM (SELECT arrayJoin(['a', 'cat', concat(repeat('b', 16000), 'x')]) AS s)
    WHERE s LIKE concat(repeat('b', 15999), '%') OR s LIKE 'c%'
    SETTINGS optimize_or_like_chain = 1, optimize_or_like_chain_min_patterns = 1, allow_hyperscan = 1)
WHERE explain LIKE '%function_name: multiMatchAny%';
