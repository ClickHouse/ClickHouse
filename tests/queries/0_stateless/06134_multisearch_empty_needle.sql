-- https://github.com/ClickHouse/ClickHouse/issues/136385
-- An empty needle matches every string, including the empty one.

-- `optimize_or_like_chain` rewrites `s LIKE '%%' OR ...` to `multiSearchAny(s, ['', ...])`
-- and `s ILIKE '%%' OR ...` to `multiSearchAnyCaseInsensitiveUTF8`.
SELECT 'LIKE, empty haystack';
SELECT count()
FROM values('s String', '')
WHERE s LIKE '%%' OR s LIKE '%a%' OR s LIKE '%b%' OR s LIKE '%c%'
SETTINGS optimize_or_like_chain = 1;

SELECT count()
FROM values('s String', '')
WHERE s LIKE '%%' OR s LIKE '%a%' OR s LIKE '%b%' OR s LIKE '%c%'
SETTINGS optimize_or_like_chain = 0;

SELECT 'ILIKE, empty haystack';
SELECT count()
FROM values('s String', '')
WHERE s ILIKE '%%' OR s ILIKE '%a%' OR s ILIKE '%b%' OR s ILIKE '%c%'
SETTINGS optimize_or_like_chain = 1;

SELECT count()
FROM values('s String', '')
WHERE s ILIKE '%%' OR s ILIKE '%a%' OR s ILIKE '%b%' OR s ILIKE '%c%'
SETTINGS optimize_or_like_chain = 0;

-- Constant needle list, handled by `MultiVolnitskyBase::searchOne`.
SELECT 'multiSearchAny, constant needles';
SELECT multiSearchAny(materialize(''), ['']);
SELECT multiSearchAny(materialize(''), ['', 'a']);
SELECT multiSearchAny(materialize(''), ['a', '']);
SELECT multiSearchAny(materialize(''), ['a']);

-- Needle list from a column, handled by `MultiSearchImpl::vectorVector`.
SELECT 'multiSearchAny, needles from a column';
SELECT multiSearchAny(materialize(''), materialize(['']));
SELECT multiSearchAny(materialize(''), materialize(['', 'a']));
SELECT multiSearchAny(materialize(''), materialize(['a', '']));
SELECT multiSearchAny(materialize(''), materialize(['a']));

SELECT 'multiSearchAnyCaseInsensitiveUTF8';
SELECT multiSearchAnyCaseInsensitiveUTF8(materialize(''), ['', 'a']);
SELECT multiSearchAnyCaseInsensitiveUTF8(materialize(''), materialize(['', 'a']));

-- Handled by `MultiVolnitskyBase::searchOneFirstIndex`, `searchOneFirstPosition` and `searchOneAll`,
-- for both a constant needle list and needles from a column.
SELECT 'multiSearchFirstIndex';
SELECT multiSearchFirstIndex(materialize(''), ['']);
SELECT multiSearchFirstIndex(materialize(''), ['a', '']);
SELECT multiSearchFirstIndex(materialize(''), materialize(['']));

SELECT 'multiSearchFirstPosition';
SELECT multiSearchFirstPosition(materialize(''), ['']);
SELECT multiSearchFirstPosition(materialize(''), ['a', '']);
SELECT multiSearchFirstPosition(materialize(''), materialize(['']));

SELECT 'multiSearchAllPositions';
SELECT multiSearchAllPositions(materialize(''), ['']);
SELECT multiSearchAllPositions(materialize(''), ['a', '']);
SELECT multiSearchAllPositions(materialize(''), materialize(['']));
