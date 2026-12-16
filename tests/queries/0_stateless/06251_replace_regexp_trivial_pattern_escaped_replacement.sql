-- A pattern without metacharacters on a non-constant haystack is replaced by plain string search internally.
-- `\0` and `\` escapes in the replacement must give the same result as for a constant haystack (issue #142369).

SELECT
    replaceRegexpAll('abc', 'b', '\\0') AS const_r0,
    replaceRegexpAll(materialize('abc'), 'b', '\\0') AS col_r0,
    replaceRegexpOne('abc', 'b', '\\\\') AS const_bs,
    replaceRegexpOne(materialize('abc'), 'b', '\\\\') AS col_bs;

SELECT
    s,
    replaceRegexpAll(s, '/', '<\\0>'),
    replaceRegexpOne(s, '/', '<\\0>'),
    replaceRegexpAll(s, '/', '\\0\\0'),
    replaceRegexpAll(s, '/', 'x\\y'),
    replaceRegexpAll(s, '/', '\\\\')
FROM (SELECT arrayJoin(['a/b/c', '/', 'abc', '']) AS s)
SETTINGS compile_regular_expressions = 0;

SELECT
    s,
    replaceRegexpAll(s, '/', '<\\0>'),
    replaceRegexpOne(s, '/', '<\\0>'),
    replaceRegexpAll(s, '/', '\\0\\0'),
    replaceRegexpAll(s, '/', 'x\\y'),
    replaceRegexpAll(s, '/', '\\\\')
FROM (SELECT arrayJoin(['a/b/c', '/', 'abc', '']) AS s)
SETTINGS compile_regular_expressions = 1, min_count_to_compile_regular_expression = 0;

SELECT replaceRegexpAll(toLowCardinality(materialize('a/b/c')), '/', '<\\0>');

-- An escaped backslash followed by a digit is a literal backslash and digit, not a substitution.
SELECT
    replaceRegexpAll('a/b', '/', '\\\\1'),
    replaceRegexpAll(materialize('a/b'), '/', '\\\\1'),
    replaceRegexpOne(materialize('a/b'), '(/)', '\\\\2\\1');
