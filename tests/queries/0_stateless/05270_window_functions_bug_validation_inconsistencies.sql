-- Checks of window definitions and modifiers that are inconsistent today.
-- This test pins the current behaviour so that a fix has to update the reference.

SELECT '-- A window function inside PARTITION BY or ORDER BY of an inline window is not rejected during analysis';
-- The query fails later with a missing column. The same in a WINDOW clause is rejected with ILLEGAL_AGGREGATION,
-- which is the error the inline form should give as well.
SELECT count() OVER (PARTITION BY row_number() OVER (ORDER BY number)) FROM numbers(3); -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
SELECT count() OVER (ORDER BY row_number() OVER (ORDER BY number)) FROM numbers(3); -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
SELECT count() OVER (PARTITION BY number % 2 ORDER BY sum(number) OVER (ORDER BY number)) FROM numbers(3); -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
SELECT count() OVER w FROM numbers(3) WINDOW w AS (PARTITION BY row_number() OVER (ORDER BY number)); -- { serverError ILLEGAL_AGGREGATION }
SELECT count() OVER w FROM numbers(3) WINDOW w AS (ORDER BY row_number() OVER (ORDER BY number)); -- { serverError ILLEGAL_AGGREGATION }

SELECT '-- The largest 32-bit offset, 2147483647, is rejected although the message asks for a 32-bit integer; 2147483646 is accepted';
SELECT count() OVER (ORDER BY number ROWS BETWEEN 2147483647 PRECEDING AND CURRENT ROW) FROM numbers(3); -- { serverError BAD_ARGUMENTS }
SELECT count() OVER (ORDER BY number ROWS BETWEEN CURRENT ROW AND 2147483647 FOLLOWING) FROM numbers(3); -- { serverError BAD_ARGUMENTS }
SELECT count() OVER (ORDER BY number RANGE BETWEEN 2147483647 PRECEDING AND CURRENT ROW) FROM numbers(3); -- { serverError BAD_ARGUMENTS }
SELECT count() OVER (ORDER BY number GROUPS BETWEEN 2147483647 PRECEDING AND CURRENT ROW) FROM numbers(3); -- { serverError BAD_ARGUMENTS }
SELECT groupArray(c) FROM (SELECT count() OVER (ORDER BY number ROWS BETWEEN 2147483646 PRECEDING AND 2147483646 FOLLOWING) AS c FROM numbers(3));

SELECT '-- IGNORE NULLS and RESPECT NULLS are rejected on window functions that are not aggregate functions';
SELECT row_number() IGNORE NULLS OVER (ORDER BY number) FROM numbers(3); -- { serverError NOT_IMPLEMENTED }
SELECT rank() IGNORE NULLS OVER (ORDER BY number) FROM numbers(3); -- { serverError NOT_IMPLEMENTED }
SELECT dense_rank() IGNORE NULLS OVER (ORDER BY number) FROM numbers(3); -- { serverError NOT_IMPLEMENTED }
SELECT ntile(2) IGNORE NULLS OVER (ORDER BY number) FROM numbers(3); -- { serverError NOT_IMPLEMENTED }
SELECT nonNegativeDerivative(number, toDateTime(number)) IGNORE NULLS OVER (ORDER BY number) FROM numbers(3); -- { serverError NOT_IMPLEMENTED }
SELECT row_number() RESPECT NULLS OVER (ORDER BY number) FROM numbers(3); -- { serverError NOT_IMPLEMENTED }
SELECT lag(number) RESPECT NULLS OVER (ORDER BY number) FROM numbers(3); -- { serverError NOT_IMPLEMENTED }
SELECT lag(x) IGNORE NULLS OVER (ORDER BY id) FROM VALUES('id Int64, x Nullable(Int64)', (1, 10), (2, NULL), (3, 30)); -- { serverError NOT_IMPLEMENTED }
SELECT lead(x) IGNORE NULLS OVER (ORDER BY id) FROM VALUES('id Int64, x Nullable(Int64)', (1, 10), (2, NULL), (3, 30)); -- { serverError NOT_IMPLEMENTED }
SELECT lagInFrame(x) IGNORE NULLS OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM VALUES('id Int64, x Nullable(Int64)', (1, 10), (2, NULL), (3, 30)); -- { serverError NOT_IMPLEMENTED }
SELECT leadInFrame(x) IGNORE NULLS OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM VALUES('id Int64, x Nullable(Int64)', (1, 10), (2, NULL), (3, 30)); -- { serverError NOT_IMPLEMENTED }
SELECT nth_value(x, 2) IGNORE NULLS OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM VALUES('id Int64, x Nullable(Int64)', (1, 10), (2, NULL), (3, 30)); -- { serverError NOT_IMPLEMENTED }
SELECT LAG(x) ignore nulls OVER w FROM VALUES('id Int64, x Nullable(Int64)', (1, 10), (2, NULL), (3, 30)) WINDOW w AS (ORDER BY id); -- { serverError NOT_IMPLEMENTED }
SELECT lag(number) IGNORE NULLS OVER (ORDER BY number) FROM numbers(3); -- { serverError NOT_IMPLEMENTED }
SELECT id, x, lag(x) OVER w, lead(x) OVER w, nth_value(x, 2) OVER w,
    last_value(x) IGNORE NULLS OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS last_non_null_before
FROM VALUES('id Int64, x Nullable(Int64)', (1, 10), (2, NULL), (3, 30))
WINDOW w AS (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) ORDER BY id;
