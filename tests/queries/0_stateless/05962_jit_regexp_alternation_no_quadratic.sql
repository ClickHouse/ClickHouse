-- The JIT-compiled regexp matcher must stay linear when a quantifier other than the leading one is entered inside a
-- run that the search has already scanned from an earlier start position: in a branch of an alternation, after a
-- fixed-width prefix, or a bounded one. A quadratic matcher would time out on the 4000000-byte inputs below.
-- The haystacks are not constant: `match` of a constant haystack does not use the JIT.

SET compile_regular_expressions = 1;
SET min_count_to_compile_regular_expression = 0;

SELECT '-- correctness parity with RE2 on short inputs';
SELECT match(materialize(repeat('\t', 137)), '\\s*=\\s*| |\\] '), match(materialize(concat(repeat('\t', 137), '=')), '\\s*=\\s*| |\\] ');
SELECT match(materialize(concat(repeat('1', 137), 'b')), '[0-9]+a|x'), match(materialize(concat(repeat('1', 137), 'a')), '[0-9]+a|x');
SELECT extractAll(materialize(concat(repeat('a', 10), '=', repeat('1', 3), 'b=')), '([a-z]+)=|([0-9]+)');
SELECT match(materialize(concat(repeat('1', 137), 'x')), '\\d\\d+x'), match(materialize(concat('a', repeat('a1', 70), 'b')), 'a[a0-9]+b');
SELECT match(materialize(concat(repeat('a', 137), '=x')), '(?:[a-z]+=|[0-9]+)x');
SELECT extractAll(materialize(concat(repeat('1', 40), 'a', repeat('1', 3), 'a')), '[0-9]{1,30}a');
SELECT replaceRegexpAll(materialize(concat(repeat('1', 40), 'a1a')), '[0-9]{1,30}a|x', '<\\0>');

-- `repeat` caps its count at 1000000, so nest it to build a 4000000-byte run.
SELECT '-- alternation: a branch begins with an unbounded quantifier';
SELECT match(materialize(repeat(repeat('\t', 1000000), 4)), '\\s*=\\s*| |\\] ');
SELECT match(materialize(concat(repeat(repeat('1', 1000000), 4), 'b')), '[0-9]+a|x');
SELECT extract(materialize(repeat(repeat('a', 1000000), 4)), '([a-z]+)=|([0-9]+)') = '';
SELECT match(materialize(repeat(repeat('a', 1000000), 4)), '(?:[a-z]+=|[0-9]+)x');

SELECT '-- the run of a later quantifier can contain later start positions';
SELECT match(materialize(repeat(repeat('1', 1000000), 4)), '\\d\\d+x');
SELECT match(materialize(repeat(repeat('a', 1000000), 4)), 'a[a0-9]+b');

SELECT '-- a bounded quantifier scans each byte once, not `max` bytes from every start position';
SELECT match(materialize(repeat(repeat('1', 1000000), 4)), '[0-9]{1,1000}a');
SELECT match(materialize(repeat(repeat('1', 1000000), 4)), 'x|[0-9]{900,1000}a');
