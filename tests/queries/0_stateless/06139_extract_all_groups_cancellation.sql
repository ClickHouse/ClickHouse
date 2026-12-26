-- extractAllGroupsVertical and extractAllGroupsHorizontal check the query time limit while they match one value.
-- The arguments are constants, so the call runs while the query is analysed. With timeout_overflow_mode = 'break', only the
-- function's own check can raise the timeout there. The check runs once per 65536 units: a match costs 1 unit, 1 per group,
-- 1 per 16 bytes scanned and 1 per 16 bytes after it, at most 1024, as the search can read to the end of the value; a row
-- copied by the horizontal form costs 1 unit, 1 per element and 1 per 16 bytes.

-- 200000 matches.
SELECT length(extractAllGroupsVertical(repeat('a', 200000), '(a)')) SETTINGS ast_fuzzer_runs = 0;
SELECT length(extractAllGroupsVertical(repeat('a', 200000), '(a)'))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

-- 51300 units of matches, then the failing search over the last 600000 bytes.
SELECT length(extractAllGroupsVertical(repeat('a', 50) || repeat('b', 600000), '(a)')) SETTINGS ast_fuzzer_runs = 0;
SELECT length(extractAllGroupsVertical(repeat('a', 50) || repeat('b', 600000), '(a)'))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

-- 200000 empty matches.
SELECT length(extractAllGroupsVertical(repeat('b', 200000), '(a*)')) SETTINGS ast_fuzzer_runs = 0;
SELECT length(extractAllGroupsVertical(repeat('b', 200000), '(a*)'))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

-- 20000 matches 32 bytes apart: the copy of the result alone stays under one check.
SELECT length(extractAllGroupsHorizontal(repeat(repeat('b', 31) || 'a', 20000), '(a)')[1])
SETTINGS regexp_max_matches_per_row = 1000000, ast_fuzzer_runs = 0;
SELECT length(extractAllGroupsHorizontal(repeat(repeat('b', 31) || 'a', 20000), '(a)')[1])
SETTINGS regexp_max_matches_per_row = 1000000, max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

-- 15005 units for one match, then the copy of its 4 groups of 240000 bytes.
SELECT length(extractAllGroupsHorizontal(repeat('a', 240000), '((((a+))))')[1])
SETTINGS regexp_max_matches_per_row = 1000000, ast_fuzzer_runs = 0;
SELECT length(extractAllGroupsHorizontal(repeat('a', 240000), '((((a+))))')[1])
SETTINGS regexp_max_matches_per_row = 1000000, max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

-- 20520 units of matches, then the failing search over the last 750000 bytes.
SELECT length(extractAllGroupsHorizontal(repeat('a', 20) || repeat('b', 750000), '(a)')[1])
SETTINGS regexp_max_matches_per_row = 1000000, ast_fuzzer_runs = 0;
SELECT length(extractAllGroupsHorizontal(repeat('a', 20) || repeat('b', 750000), '(a)')[1])
SETTINGS regexp_max_matches_per_row = 1000000, max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

-- 45000 empty matches: the copy of the result alone stays under one check.
SELECT length(extractAllGroupsHorizontal(repeat('b', 45000), '(a*)')[1])
SETTINGS regexp_max_matches_per_row = 1000000, ast_fuzzer_runs = 0;
SELECT length(extractAllGroupsHorizontal(repeat('b', 45000), '(a*)')[1])
SETTINGS regexp_max_matches_per_row = 1000000, max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

-- 100 matches, each found only after the search reads the rest of the value: 102600 units of matches.
SELECT length(extractAllGroupsVertical(repeat('a', 100) || repeat('d', 200000), '(a[^c]*c|a)')) SETTINGS ast_fuzzer_runs = 0;
SELECT length(extractAllGroupsVertical(repeat('a', 100) || repeat('d', 200000), '(a[^c]*c|a)'))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }
SELECT length(extractAllGroupsHorizontal(repeat('a', 100) || repeat('d', 200000), '(a[^c]*c|a)')[1]) SETTINGS ast_fuzzer_runs = 0;
SELECT length(extractAllGroupsHorizontal(repeat('a', 100) || repeat('d', 200000), '(a[^c]*c|a)')[1])
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }
