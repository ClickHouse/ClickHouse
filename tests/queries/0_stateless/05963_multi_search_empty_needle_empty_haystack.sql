-- An empty needle is found at position 1 of every haystack, an empty one included, like `position('', '')`.
SELECT 'any', multiSearchAny(materialize(''), ['']), multiSearchAnyUTF8(materialize(''), ['a', '']), multiSearchAnyCaseInsensitive(materialize(''), ['']), multiSearchAnyCaseInsensitiveUTF8(materialize(''), ['a', '']), multiSearchAny(materialize(''), materialize(['a', ''])), multiSearchAny('', ['']);
SELECT 'first position', multiSearchFirstPosition(materialize(''), ['a', '']), multiSearchFirstPositionCaseInsensitiveUTF8(materialize(''), materialize(['a', '']));
SELECT 'first index', multiSearchFirstIndex(materialize(''), ['a', '']), multiSearchFirstIndexUTF8(materialize(''), materialize(['a', '']));
SELECT 'all positions', multiSearchAllPositions(materialize(''), ['a', '']), multiSearchAllPositionsCaseInsensitive(materialize(''), materialize(['a', '']));
SELECT 'not found', multiSearchAny(materialize(''), ['a']), multiSearchFirstIndex(materialize(''), materialize(['a']));

-- `optimize_or_like_chain` rewrites this chain to `multiSearchAny` with the empty needle of `'%%'`.
SET optimize_or_like_chain_min_substrings = 4;

DROP TABLE IF EXISTS t_multi_search_empty_needle;
CREATE TABLE t_multi_search_empty_needle (s String) ENGINE = Memory;
INSERT INTO t_multi_search_empty_needle VALUES (''), ('a'), ('x');

SELECT 'like', count() FROM t_multi_search_empty_needle WHERE s LIKE '%%' OR s LIKE '%a%' OR s LIKE '%b%' OR s LIKE '%c%' SETTINGS optimize_or_like_chain = 0;
SELECT 'like', count() FROM t_multi_search_empty_needle WHERE s LIKE '%%' OR s LIKE '%a%' OR s LIKE '%b%' OR s LIKE '%c%' SETTINGS optimize_or_like_chain = 1;
SELECT 'ilike', count() FROM t_multi_search_empty_needle WHERE s ILIKE '%a%' OR s ILIKE '%%' OR s ILIKE '%b%' OR s ILIKE '%c%' SETTINGS optimize_or_like_chain = 0;
SELECT 'ilike', count() FROM t_multi_search_empty_needle WHERE s ILIKE '%a%' OR s ILIKE '%%' OR s ILIKE '%b%' OR s ILIKE '%c%' SETTINGS optimize_or_like_chain = 1;
SELECT 'rewritten', count() FROM (EXPLAIN QUERY TREE SELECT count() FROM t_multi_search_empty_needle WHERE s LIKE '%%' OR s LIKE '%a%' OR s LIKE '%b%' OR s LIKE '%c%' SETTINGS optimize_or_like_chain = 1) WHERE explain ILIKE '%function_name: multiSearchAny,%';

DROP TABLE t_multi_search_empty_needle;
