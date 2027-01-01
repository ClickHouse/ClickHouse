-- Which `position(...) <cmp> constant` predicates the text index may answer by itself.
-- `position` returns 0 when the needle is absent and its 1-based offset otherwise
-- (docs/reference/functions/regular-functions/string-search-functions.mdx, `position`), so the row set
-- printed below follows from the predicate alone. Each query prints the rows it selects, not only how many,
-- so a wrong index decision that keeps the row count shows up too. Below, `p` is `position(s, 'alpha')`:
-- 1 in the first row, 0 in the second and 4 in the third, so the needle being present and the predicate
-- being true are independent facts.
-- The index may replace the predicate only when the predicate rejects 0 and accepts every position from 1 on.
-- That decision depends on the type of the constant (a negative constant is `Int64`, not `UInt64`) and on which
-- side of the comparison `position` stands. Each predicate therefore runs twice, with and without the index:
-- the index must never change the result.

SET use_query_condition_cache = 0; -- a cached verdict would answer a repeated query without the index

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    s String,
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY tuple()
SETTINGS index_granularity = 1;

INSERT INTO tab VALUES ('alpha beta'), ('gamma delta'), ('xy alpha');

SELECT '-- A lower bound of 1 is exactly "the needle is present", so the index may answer it';

SELECT 'p >= toInt64(1)  [index]', arraySort(groupArray(s)) FROM tab WHERE position(s, 'alpha') >= toInt64(1) SETTINGS use_skip_indexes = 1;
SELECT 'p >= toInt64(1)  [no index]', arraySort(groupArray(s)) FROM tab WHERE position(s, 'alpha') >= toInt64(1) SETTINGS use_skip_indexes = 0;

SELECT 'toInt64(1) <= p  [index]', arraySort(groupArray(s)) FROM tab WHERE toInt64(1) <= position(s, 'alpha') SETTINGS use_skip_indexes = 1;
SELECT 'toInt64(1) <= p  [no index]', arraySort(groupArray(s)) FROM tab WHERE toInt64(1) <= position(s, 'alpha') SETTINGS use_skip_indexes = 0;

SELECT '-- A negative constant rejects every position, so no row matches';

SELECT 'toInt64(-1) >= p  [index]', arraySort(groupArray(s)) FROM tab WHERE toInt64(-1) >= position(s, 'alpha') SETTINGS use_skip_indexes = 1;
SELECT 'toInt64(-1) >= p  [no index]', arraySort(groupArray(s)) FROM tab WHERE toInt64(-1) >= position(s, 'alpha') SETTINGS use_skip_indexes = 0;

SELECT 'p <= toInt64(-1)  [index]', arraySort(groupArray(s)) FROM tab WHERE position(s, 'alpha') <= toInt64(-1) SETTINGS use_skip_indexes = 1;
SELECT 'p <= toInt64(-1)  [no index]', arraySort(groupArray(s)) FROM tab WHERE position(s, 'alpha') <= toInt64(-1) SETTINGS use_skip_indexes = 0;

SELECT '-- A negative constant on the other side accepts 0 too, so the index must not prune';

SELECT 'p >= toInt64(-1)  [index]', arraySort(groupArray(s)) FROM tab WHERE position(s, 'alpha') >= toInt64(-1) SETTINGS use_skip_indexes = 1;
SELECT 'p >= toInt64(-1)  [no index]', arraySort(groupArray(s)) FROM tab WHERE position(s, 'alpha') >= toInt64(-1) SETTINGS use_skip_indexes = 0;

SELECT 'toInt64(-1) <= p  [index]', arraySort(groupArray(s)) FROM tab WHERE toInt64(-1) <= position(s, 'alpha') SETTINGS use_skip_indexes = 1;
SELECT 'toInt64(-1) <= p  [no index]', arraySort(groupArray(s)) FROM tab WHERE toInt64(-1) <= position(s, 'alpha') SETTINGS use_skip_indexes = 0;

SELECT '-- An upper bound of 2 accepts 0 but rejects position 4: a wrong replacement swaps row 2 for row 3';

SELECT 'toInt64(2) >= p  [index]', arraySort(groupArray(s)) FROM tab WHERE toInt64(2) >= position(s, 'alpha') SETTINGS use_skip_indexes = 1;
SELECT 'toInt64(2) >= p  [no index]', arraySort(groupArray(s)) FROM tab WHERE toInt64(2) >= position(s, 'alpha') SETTINGS use_skip_indexes = 0;

SELECT 'p <= toInt64(2)  [index]', arraySort(groupArray(s)) FROM tab WHERE position(s, 'alpha') <= toInt64(2) SETTINGS use_skip_indexes = 1;
SELECT 'p <= toInt64(2)  [no index]', arraySort(groupArray(s)) FROM tab WHERE position(s, 'alpha') <= toInt64(2) SETTINGS use_skip_indexes = 0;

SELECT '-- bitAnd is not a comparison: only position 1 is odd, so replacing it by "needle present" would add row 3';

SELECT 'bitAnd(p, 1)  [index]', arraySort(groupArray(s)) FROM tab WHERE bitAnd(position(s, 'alpha'), 1) SETTINGS use_skip_indexes = 1;
SELECT 'bitAnd(p, 1)  [no index]', arraySort(groupArray(s)) FROM tab WHERE bitAnd(position(s, 'alpha'), 1) SETTINGS use_skip_indexes = 0;

DROP TABLE tab;
