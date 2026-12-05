-- Tags: no-fasttest
-- no-fasttest: uses base64Encode, which is not built in the fast test.
-- FixedString(N, 'representation'): values are stored as N raw bytes and converted from/to Hex, Base64, Base64URL or Base58 text.

SELECT '-- The conversion of a block of large Base58 values obeys the time limit';
SELECT sum(length(toString(CAST(toFixedString(materialize(repeat('a', 1024)), 1024) AS FixedString(1024, 'Base58')))))
FROM numbers(262144)
SETTINGS allow_suspicious_fixed_string_types = 1, max_block_size = 262144, max_execution_time = 1, timeout_before_checking_execution_speed = 0; -- { serverError TIMEOUT_EXCEEDED }

SELECT '-- The text output of a block of large Base58 values obeys the time limit';
SELECT sum(length(formatRowNoNewline('TSV', CAST(toFixedString(materialize(repeat('a', 1024)), 1024) AS FixedString(1024, 'Base58')))))
FROM numbers(262144)
SETTINGS allow_suspicious_fixed_string_types = 1, max_block_size = 262144, max_execution_time = 1, timeout_before_checking_execution_speed = 0; -- { serverError TIMEOUT_EXCEEDED }
