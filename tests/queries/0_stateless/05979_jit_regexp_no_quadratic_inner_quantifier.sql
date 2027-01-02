-- The JIT-compiled regexp matcher must stay linear when a quantifier other than the leading one is entered inside a
-- run that the search has already scanned from an earlier start position: after a fixed-width prefix, after an
-- optional group, or a bounded one. A quadratic matcher would time out on the 4000000-byte inputs below.
-- The haystacks are not constant: `match` of a constant haystack does not use the JIT.

SET compile_regular_expressions = 1;
SET min_count_to_compile_regular_expression = 0;

SELECT '-- correctness parity with RE2 on short inputs';
SELECT match(materialize(concat(repeat('1', 137), 'x')), '\\d\\d+x'), match(materialize(repeat('1', 137)), '\\d\\d+x');
SELECT match(materialize(concat('a', repeat('a1', 70), 'b')), 'a[a0-9]+b'), match(materialize(repeat('a', 137)), 'a[a0-9]+b');
SELECT match(materialize(concat('ab', repeat('1', 137), 'x')), '(?:ab)?[0-9]+x'), match(materialize(repeat('1', 137)), '(?:ab)?[0-9]+x');
SELECT extract(materialize(concat('a', repeat('1', 20), 'x')), '(\\d)(\\d+)x');
SELECT extractAll(materialize(concat(repeat('1', 40), 'a', repeat('1', 3), 'a')), '[0-9]{1,30}a');
SELECT replaceRegexpAll(materialize(concat(repeat('1', 40), 'a1a')), '[0-9]{1,30}a', '<\\0>');
-- Short and empty runs: the quantifier is tried from every start position, mostly at a byte outside of its set.
SELECT extract(materialize('metric=1 status=2 latency=3us took=45ms'), '[-+]?[0-9]+ms'), extract(materialize('metric=1 status=2 latency=3us'), '[-+]?[0-9]+ms');
SELECT extractAll(materialize('1 22b -3ms +44ms 5m ms 678ms 9'), '[-+]?[0-9]+ms'), extractAll(materialize('1x 22 333x 4444'), '\\d\\d+x');
SELECT extractAll(materialize('a1 12345678901234567890a 123456789012345678901234567890a'), '\\d[0-9]{17,20}a');

-- `repeat` caps its count at 1000000, so nest it to build a 4000000-byte run.
SELECT '-- the run of a later quantifier can contain later start positions';
SELECT match(materialize(repeat(repeat('1', 1000000), 4)), '\\d\\d+x');
SELECT match(materialize(repeat(repeat('a', 1000000), 4)), 'a[a0-9]+b');
SELECT match(materialize(repeat(repeat('1', 1000000), 4)), '(?:ab)?[0-9]+x');
SELECT extract(materialize(repeat(repeat('1', 1000000), 4)), '(\\d)(\\d+)x') = '';

SELECT '-- a bounded quantifier scans each byte once, not `max` bytes from every start position';
-- `ast_fuzzer_runs = 0`: in a block of several such strings, RE2 can need minutes for one under a sanitizer, and a search cannot be interrupted.
SELECT match(materialize(repeat(repeat('1', 1000000), 4)), '[0-9]{1,1000}a') SETTINGS ast_fuzzer_runs = 0;
SELECT match(materialize(repeat(repeat('1', 1000000), 4)), '\\d[0-9]{900,1000}a') SETTINGS ast_fuzzer_runs = 0;
