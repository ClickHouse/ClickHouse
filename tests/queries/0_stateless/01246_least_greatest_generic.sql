SELECT least('hello', 'world');
SELECT greatest('hello', 'world');
SELECT least('hello', 'world', '');
SELECT greatest('hello', 'world', 'z');

SELECT least('hello');
SELECT greatest('world');

SELECT least(1, inf, nan);
SELECT least(1, inf, nan, NULL);
SELECT greatest(1, inf, nan, NULL);
SELECT greatest(1, inf, nan);
SELECT greatest(1, inf);

SELECT least(0., -0.);
SELECT least(toNullable(123), 456);

SELECT LEAST(-1, 18446744073709551615) x, toTypeName(x);
-- This can be improved
SELECT LEAST(-1., 18446744073709551615); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT LEAST(-1., 18446744073709551615.);
SELECT greatest(-1, 1, 4294967295);

SELECT greatest([], ['hello'], ['world']);

SELECT least([[[], []]], [[[]]], [[[]], [[]]]);
SELECT greatest([[[], []]], [[[]]], [[[]], [[]]]);

SELECT least([], [NULL]);
SELECT greatest([], [NULL]);

SELECT LEAST([NULL], [0]);
SELECT GREATEST([NULL], [0]);

-- A `NULL` element participates in array ordering, while a top-level `NULL` argument is skipped.
WITH CAST([1, NULL] AS Array(Nullable(Int32))) AS x, CAST([1, 0] AS Array(Nullable(Int32))) AS y
SELECT greatest(x, y), greatest(y, x), least(x, y), least(y, x),
       greatest(materialize(x), materialize(y)), greatest(y, materialize(x)), greatest(materialize(y), x);
SELECT greatest([NULL, 1], [NULL, 2]), greatest([1, NULL], [2, 0]), greatest([1, NULL], [1, NULL, 0]);
SELECT greatest([toNullable(nan)], [toNullable(1.)]), greatest([toNullable(1.)], [toNullable(nan)]);

SELECT Greatest();  -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
