-- A regular expression longer than 8 MiB is refused before it is parsed. Parsing such a pattern allocated tens of
-- bytes per pattern byte that `max_memory_usage` did not stop, and RE2 then refused it as too large anyway.

SELECT match('x', concat(repeat(repeat('a.', 1024), 8192), '.')) SETTINGS log_comment = 'size_limit_match'; -- { serverError CANNOT_COMPILE_REGEXP }
SELECT match('x', materialize(concat(repeat(repeat('a.', 1024), 8192), '.'))) SETTINGS log_comment = 'size_limit_match_column'; -- { serverError CANNOT_COMPILE_REGEXP }
-- The JIT parser stops at a bare `.`, so its pattern uses `\d`.
SELECT match(materialize('x'), repeat(repeat('ab\\d', 1024), 4096)) SETTINGS compile_regular_expressions = 1, min_count_to_compile_regular_expression = 0, log_comment = 'size_limit_match_jit'; -- { serverError CANNOT_COMPILE_REGEXP }
SELECT match(materialize('x'), concat(repeat(repeat('a.', 1024), 8192), '.')) SETTINGS compile_regular_expressions = 1, compile_regular_expressions_to_bitstreams = 1, min_count_to_compile_regular_expression = 0, log_comment = 'size_limit_match_bitstream'; -- { serverError CANNOT_COMPILE_REGEXP }
SELECT extract('x', (SELECT concat('(a)', repeat(repeat('a.', 1024), 8192)))) SETTINGS log_comment = 'size_limit_extract'; -- { serverError CANNOT_COMPILE_REGEXP }
SELECT replaceRegexpAll(materialize('x'), concat(repeat(repeat('a.', 1024), 8192), '.'), 'y') SETTINGS log_comment = 'size_limit_replace_1'; -- { serverError BAD_ARGUMENTS }
SELECT replaceRegexpAll(materialize('x'), materialize(concat(repeat(repeat('a.', 1024), 8192), '.')), 'y') SETTINGS log_comment = 'size_limit_replace_2'; -- { serverError BAD_ARGUMENTS }
SELECT replaceRegexpAll(materialize('x'), concat(repeat(repeat('a.', 1024), 8192), '.'), materialize('y')) SETTINGS log_comment = 'size_limit_replace_3'; -- { serverError BAD_ARGUMENTS }
SELECT replaceRegexpAll(materialize('x'), materialize(concat(repeat(repeat('a.', 1024), 8192), '.')), materialize('y')) SETTINGS log_comment = 'size_limit_replace_4'; -- { serverError BAD_ARGUMENTS }
SELECT replaceRegexpOne(materialize(toFixedString('x', 1)), concat(repeat(repeat('a.', 1024), 8192), '.'), 'y') SETTINGS log_comment = 'size_limit_replace_5'; -- { serverError BAD_ARGUMENTS }

-- An 8 MiB plain-string pattern is still accepted.
SELECT match(repeat(repeat('a', 1024), 8192), repeat(repeat('a', 1024), 8192));

-- The refused patterns were not parsed: each query stayed far below what parsing a 16 MiB pattern allocates.
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, memory_usage < 300000000
FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase()
    AND log_comment LIKE 'size\_limit\_%' AND type IN ('ExceptionBeforeStart', 'ExceptionWhileProcessing')
ORDER BY log_comment;
