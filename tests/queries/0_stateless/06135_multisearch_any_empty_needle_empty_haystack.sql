-- https://github.com/ClickHouse/ClickHouse/issues/136385
-- `optimize_or_like_chain` rewrites `s LIKE '%%' OR ...` to `multiSearchAny(s, ['', ...])`,
-- and `s ILIKE '%%' OR ...` to `multiSearchAnyCaseInsensitiveUTF8`.
-- `LIKE '%%'` matches every string, so these calls must match the empty string too.

-- Constant haystack. The needles become a column, which takes the per-row-needle path.
SELECT multiSearchAny('', ['']);
SELECT multiSearchAnyCaseInsensitiveUTF8('', ['']);

-- Column haystack with constant needles. The path the rewritten `LIKE` chain takes.
SELECT multiSearchAny(materialize(''), ['']);
SELECT multiSearchAnyCaseInsensitiveUTF8(materialize(''), ['']);
