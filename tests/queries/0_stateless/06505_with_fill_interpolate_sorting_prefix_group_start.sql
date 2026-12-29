-- With `use_with_fill_by_sorting_prefix`, `INTERPOLATE` must not read a row of the previous sorting prefix group.

SELECT '-- FROM is less than the first value of the group';
SELECT g, x, v FROM VALUES('g UInt64, x UInt64, v UInt64', (1, 1, 100), (1, 2, 200), (2, 3, 999))
ORDER BY g, x WITH FILL FROM 1 TO 4 INTERPOLATE (v AS v);

SELECT '-- expressions, constant and not';
SELECT g, x, v, w FROM VALUES('g UInt64, x UInt64, v UInt64, w UInt64', (1, 1, 100, 1), (1, 2, 200, 2), (2, 3, 999, 3))
ORDER BY g, x WITH FILL FROM 1 TO 4 INTERPOLATE (v AS v + 1, w AS 9999);

SELECT '-- DESC';
SELECT g, x, v FROM VALUES('g UInt64, x UInt64, v UInt64', (1, 3, 100), (1, 2, 200), (2, 1, 999))
ORDER BY g, x DESC WITH FILL FROM 3 TO 0 STEP -1 INTERPOLATE (v AS v);

SELECT '-- two fill columns';
SELECT g, a, b, v FROM VALUES('g UInt64, a UInt64, b UInt64, v UInt64', (1, 1, 1, 100), (2, 1, 3, 999))
ORDER BY g, a WITH FILL, b WITH FILL FROM 1 INTERPOLATE (v AS v);

SELECT '-- a new group and a continued group at the start of a block';
SELECT g, x, v FROM (SELECT intDiv(number, 4) + 1 AS g, number % 4 * 2 + 3 AS x, (number + 1) * 100 AS v FROM numbers(8))
ORDER BY g, x WITH FILL FROM 1 INTERPOLATE (v AS v)
SETTINGS max_block_size = 2, max_threads = 1;

SELECT '-- the first value of the group is NULL';
SELECT countIf(g = 2 AND v = 200), countIf(g = 2 AND v = 0) > 0 FROM
(
    SELECT g, x, v FROM VALUES('g UInt64, x Nullable(Int64), v UInt64', (1, 1, 100), (1, 2, 200), (2, NULL, 999))
    ORDER BY g, x WITH FILL FROM 1 TO 4 INTERPOLATE (v AS v)
);

SELECT '-- there are no groups without use_with_fill_by_sorting_prefix';
SELECT g, x, v FROM VALUES('g UInt64, x UInt64, v UInt64', (1, 1, 100), (1, 2, 200), (2, 5, 999))
ORDER BY g, x WITH FILL FROM 1 TO 4 INTERPOLATE (v AS v)
SETTINGS use_with_fill_by_sorting_prefix = 0;
