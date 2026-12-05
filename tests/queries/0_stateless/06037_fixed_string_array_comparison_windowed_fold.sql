-- The comparison of `Array(String)` with `Array(FixedString)` compares the element pairs in windows of positions
-- that grow, only in the rows that are not decided yet. Check it against the comparison of `Array(String)` values,
-- for a first difference (or NULL) at every position, arrays of different lengths, and a constant side.
-- `FixedString(1)` holding one character has no padding, so both comparisons must agree.

DROP TABLE IF EXISTS t_windowed_fold;
CREATE TABLE t_windowed_fold (a Array(Nullable(String)), b Array(FixedString(1))) ENGINE = MergeTree ORDER BY tuple();

INSERT INTO t_windowed_fold
SELECT
    arrayMap(i -> if(i = intDiv(number, 37) % 45 + 3, NULL, toString(i % 10)), range(number % 37)),
    arrayMap(i -> toFixedString(if(i = intDiv(number, 37) % 40, 'x', toString(i % 10)), 1), range(greatest(toInt64(number % 37) + toInt64(number % 3) - 1, 0)))
FROM numbers(5000);

SELECT 'column vs column';
SELECT
    countIf((a = b) != (a = CAST(b, 'Array(String)'))),
    countIf((a != b) != (a != CAST(b, 'Array(String)'))),
    countIf((a < b) != (a < CAST(b, 'Array(String)'))),
    countIf((a <= b) != (a <= CAST(b, 'Array(String)'))),
    countIf((a > b) != (a > CAST(b, 'Array(String)'))),
    countIf((a >= b) != (a >= CAST(b, 'Array(String)'))),
    countIf(isDistinctFrom(a, b) != isDistinctFrom(a, CAST(b, 'Array(String)'))),
    countIf(isNotDistinctFrom(a, b) != isNotDistinctFrom(a, CAST(b, 'Array(String)'))),
    countIf(a = b),
    countIf(a < b)
FROM t_windowed_fold
SETTINGS max_block_size = 777;

SELECT 'column vs constant';
SELECT
    countIf((a = c) != (a = CAST(c, 'Array(String)'))),
    countIf((a < c) != (a < CAST(c, 'Array(String)'))),
    countIf((c >= a) != (CAST(c, 'Array(String)') >= a)),
    countIf(a = c),
    countIf(a < c)
FROM t_windowed_fold, (SELECT arrayMap(i -> toFixedString(toString(i % 10), 1), range(30)) AS c)
SETTINGS max_block_size = 777;

DROP TABLE t_windowed_fold;
