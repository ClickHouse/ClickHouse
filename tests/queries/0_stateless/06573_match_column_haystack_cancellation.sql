-- `match` with constant arguments is executed during analysis, where only the function itself checks the deadline.
-- If it does not check, it finishes the block and returns zeros, and then `intDiv` fails.
-- The haystacks have no digits, so RE2 reads them fast. The large pattern makes the function check the deadline more often.

SET compile_regular_expressions = 0; -- The JIT-compiled matcher does not use RE2.
SET max_execution_time = 0.00001;

-- Nothing else reports the deadline here.
SELECT arrayMap(x -> intDiv(1, x), [0]); -- { serverError ILLEGAL_DIVISION }

-- Constant pattern, without and with a required substring.
SELECT arrayMap(x -> intDiv(1, match(x, '[0-9]{1,1000}a')), arrayWithConstant(1000, repeat('b', 1000))); -- { serverError TIMEOUT_EXCEEDED }
SELECT arrayMap(x -> intDiv(1, match(x, '[0-9]{1,1000}abc')), arrayWithConstant(1000, 'abc' || repeat('b', 1000))); -- { serverError TIMEOUT_EXCEEDED }
SELECT arrayMap(x -> intDiv(1, match(x, '[0-9]{1,1000}a')), arrayWithConstant(1000, toFixedString(repeat('b', 1000), 1000))); -- { serverError TIMEOUT_EXCEEDED }
SELECT arrayMap(x -> intDiv(1, match(x, '[0-9]{1,1000}abc')), arrayWithConstant(1000, toFixedString('abc' || repeat('b', 1000), 1003))); -- { serverError TIMEOUT_EXCEEDED }

-- A column of patterns.
SELECT arrayMap((x, p) -> intDiv(1, match(x, p)), arrayWithConstant(1000, repeat('b', 1000)), arrayWithConstant(1000, '[0-9]{1,1000}a')); -- { serverError TIMEOUT_EXCEEDED }
SELECT arrayMap((x, p) -> intDiv(1, match(x, p)), arrayWithConstant(1000, toFixedString(repeat('b', 1000), 1000)), arrayWithConstant(1000, '[0-9]{1,1000}a')); -- { serverError TIMEOUT_EXCEEDED }

-- In the `break` mode the function finishes the block instead of failing the query.
SELECT arrayMap(x -> intDiv(1, match(x, '[0-9]{1,1000}a')), arrayWithConstant(1000, repeat('b', 1000))) SETTINGS timeout_overflow_mode = 'break'; -- { serverError ILLEGAL_DIVISION }
