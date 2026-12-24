-- Branch coverage of the SAMPLE ratio parser `parseDecimalImpl` in src/Parsers/ParserSampleRatio.cpp.
-- Expected behaviour source: the option list in the comment above `ParserSampleRatio::parseImpl`
-- (an integer, `0.12345` / `.12345` / `0.`, `1.23e-1`, `123 / 456`) and the page
-- docs/reference/statements/select/sample.mdx ("both fractional and decimal notations are supported",
-- `SAMPLE 1/2`, `SAMPLE 0.5`).
-- The parsed ratio is printed back by `ASTSampleRatio::toString` as `numerator / denominator`. The
-- parser deliberately keeps the common power of ten (the NOTE at the end of `parseDecimalImpl`), so
-- 1.5E+1 is printed as 150 / 10 and not as 15.

-- Upper-case `E` is an exponent marker, exactly like lower-case `e`: 1E+2 = 100, 1E-2 = 1/100,
-- 1.5E+1 = 15.
SELECT formatQuerySingleLine('SELECT 1 FROM numbers(1) SAMPLE 1E+2');
SELECT formatQuerySingleLine('SELECT 1 FROM numbers(1) SAMPLE 1E-2');
SELECT formatQuerySingleLine('SELECT 1 FROM numbers(1) SAMPLE 1.5E+1');

-- The denominator of a fraction may be written in the `.12345` form, without digits before the
-- decimal point: 1 / 0.5 = 2 and 0.5 / 0.5 = 1.
SELECT formatQuerySingleLine('SELECT 1 FROM numbers(1) SAMPLE 1/.5');
SELECT formatQuerySingleLine('SELECT 1 FROM numbers(1) SAMPLE 0.5/.5');

-- A tail after the number is rejected instead of being ignored: the lexer reads digits followed by
-- word characters as a single token, and dropping the tail silently would change the fraction.
SELECT formatQuerySingleLine('SELECT 1 FROM numbers(1) SAMPLE 1x'); -- { serverError SYNTAX_ERROR }

-- Neither a digit nor a decimal point: there is no ratio to parse.
SELECT formatQuerySingleLine('SELECT 1 FROM numbers(1) SAMPLE q'); -- { serverError SYNTAX_ERROR }
