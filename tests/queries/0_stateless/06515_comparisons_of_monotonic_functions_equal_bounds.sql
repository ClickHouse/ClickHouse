-- `optimize_comparisons_of_monotonic_functions` simplifies a filter that compares a monotonic function of a numeric
-- expression with a constant and also compares the expression itself with constants: a comparison of the function is
-- replaced by a comparison of the expression that implies it, and "nothing else is changed" -- the description of the
-- setting (`src/Core/Settings.cpp`, published as `optimize_comparisons_of_monotonic_functions` in
-- `docs/en/operations/settings/settings.md`). So the rows that pass the filter are the same whether a comparison of
-- the function is dropped or kept.
--
-- Here the constant of the comparison of `floor(number / 2)` is the value of `floor` at the constant of the comparison
-- of `number / 2`, so both comparisons speak about the same bound. While both of them include that bound, the
-- comparison of the expression implies the one of the function. While one of them excludes it, it does not:
-- `number / 2 >= 2` holds at `number = 4`, where `floor(number / 2)` is 2 and `floor(number / 2) > 2` is false.
-- `number / 2` runs over 0, 0.5, 1, 1.5, ..., 7.5 for `numbers(16)`.

SELECT '-- the filter as it is written';
SET optimize_comparisons_of_monotonic_functions = 0;
SELECT count() FROM numbers(16) WHERE number / 2 >= 2 AND floor(number / 2) >= 2;
SELECT count() FROM numbers(16) WHERE number / 2 >= 2 AND floor(number / 2) > 2;
SELECT count() FROM numbers(16) WHERE number / 2 >= 2 AND floor(number / 2) >= 6;
SELECT count() FROM numbers(16) WHERE number / 2 <= 2 AND floor(number / 2) <= 2;
SELECT count() FROM numbers(16) WHERE number / 2 <= 2 AND floor(number / 2) < 2;
SELECT count() FROM numbers(16) WHERE number / 2 <= 5 AND floor(number / 2) <= 2;

SELECT '-- the same rows pass while a comparison of the function may be dropped';
SET optimize_comparisons_of_monotonic_functions = 1;
-- The lower bound. `number / 2 >= 2` says that `floor(number / 2) >= 2`: both include the bound 2.
SELECT count() FROM numbers(16) WHERE number / 2 >= 2 AND floor(number / 2) >= 2;
-- It does not say that `floor(number / 2) > 2`, which excludes the bound.
SELECT count() FROM numbers(16) WHERE number / 2 >= 2 AND floor(number / 2) > 2;
-- Nor that `floor(number / 2) >= 6`, whose bound is another one.
SELECT count() FROM numbers(16) WHERE number / 2 >= 2 AND floor(number / 2) >= 6;
-- The upper bound. `number / 2 <= 2` says that `floor(number / 2) <= 2`: both include the bound 2.
SELECT count() FROM numbers(16) WHERE number / 2 <= 2 AND floor(number / 2) <= 2;
-- It does not say that `floor(number / 2) < 2`, which excludes the bound.
SELECT count() FROM numbers(16) WHERE number / 2 <= 2 AND floor(number / 2) < 2;
-- Nor does `number / 2 <= 5` say that `floor(number / 2) <= 2`, whose bound is another one.
SELECT count() FROM numbers(16) WHERE number / 2 <= 5 AND floor(number / 2) <= 2;
