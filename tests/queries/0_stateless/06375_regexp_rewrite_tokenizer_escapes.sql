-- `optimize_rewrite_regexp_functions` turns `replaceRegexpAll` into `replaceRegexpOne` when the
-- pattern provably matches at most once. To decide that, the pass tokenizes the whole pattern, so
-- every escape and every bracket construct in it is read by the pass before re2 compiles it. A
-- construct the pass cannot read makes it decline, and neither reading nor declining may change
-- what the user sees: a pattern re2 rejects still reports the same error, and a valid pattern still
-- gives the same replacement as `replaceRegexpOne` does.
-- Expected behaviour source: `replaceRegexpAll` and `replaceRegexpOne` are documented to take a
-- pattern in re2 syntax in docs/reference/functions/regular-functions/string-replace-functions.mdx,
-- and the re2 syntax reference (https://github.com/google/re2/wiki/Syntax) gives the meaning of the
-- valid patterns below: a `]` written first in a character class is a literal member of it, and a
-- `{` that starts no valid repetition is a literal as well.
-- The haystack has to come from a column: a fully constant argument is folded before the rewrite.

SET optimize_rewrite_regexp_functions = 1;

-- A pattern that re2 rejects: the pass reads the malformed construct, gives up, and the function
-- reports the re2 error - the same error as with the rewrite turned off.
SELECT 'patterns that re2 rejects';

-- `\E` without a `\Q` in front of it.
SELECT replaceRegexpAll(h, 'a\\Eb$', 'Z') FROM (SELECT materialize('ab') AS h); -- { serverError BAD_ARGUMENTS }
SELECT replaceRegexpAll(h, 'a\\Eb$', 'Z') FROM (SELECT materialize('ab') AS h) SETTINGS optimize_rewrite_regexp_functions = 0; -- { serverError BAD_ARGUMENTS }

-- A trailing backslash.
SELECT replaceRegexpAll(h, '^a\\', 'Z') FROM (SELECT materialize('ab') AS h); -- { serverError BAD_ARGUMENTS }
SELECT replaceRegexpAll(h, '^a\\', 'Z') FROM (SELECT materialize('ab') AS h) SETTINGS optimize_rewrite_regexp_functions = 0; -- { serverError BAD_ARGUMENTS }

-- An unterminated `\x{HHHH}`.
SELECT replaceRegexpAll(h, '^a\\x{41', 'Z') FROM (SELECT materialize('ab') AS h); -- { serverError BAD_ARGUMENTS }
SELECT replaceRegexpAll(h, '^a\\x{41', 'Z') FROM (SELECT materialize('ab') AS h) SETTINGS optimize_rewrite_regexp_functions = 0; -- { serverError BAD_ARGUMENTS }

-- A `\xHH` whose digits are not hexadecimal.
SELECT replaceRegexpAll(h, '^a\\xZZ', 'Z') FROM (SELECT materialize('ab') AS h); -- { serverError BAD_ARGUMENTS }
SELECT replaceRegexpAll(h, '^a\\xZZ', 'Z') FROM (SELECT materialize('ab') AS h) SETTINGS optimize_rewrite_regexp_functions = 0; -- { serverError BAD_ARGUMENTS }

-- A `\p` at the very end of the pattern, with no class name after it.
SELECT replaceRegexpAll(h, '^a\\p', 'Z') FROM (SELECT materialize('ab') AS h); -- { serverError BAD_ARGUMENTS }
SELECT replaceRegexpAll(h, '^a\\p', 'Z') FROM (SELECT materialize('ab') AS h) SETTINGS optimize_rewrite_regexp_functions = 0; -- { serverError BAD_ARGUMENTS }

-- An unterminated `\p{Name}`.
SELECT replaceRegexpAll(h, '^a\\p{Greek', 'Z') FROM (SELECT materialize('ab') AS h); -- { serverError BAD_ARGUMENTS }
SELECT replaceRegexpAll(h, '^a\\p{Greek', 'Z') FROM (SELECT materialize('ab') AS h) SETTINGS optimize_rewrite_regexp_functions = 0; -- { serverError BAD_ARGUMENTS }

-- An unterminated character class.
SELECT replaceRegexpAll(h, '^a[bc', 'Z') FROM (SELECT materialize('ab') AS h); -- { serverError BAD_ARGUMENTS }
SELECT replaceRegexpAll(h, '^a[bc', 'Z') FROM (SELECT materialize('ab') AS h) SETTINGS optimize_rewrite_regexp_functions = 0; -- { serverError BAD_ARGUMENTS }

-- An unbalanced group.
SELECT replaceRegexpAll(h, '^(ab', 'Z') FROM (SELECT materialize('ab') AS h); -- { serverError BAD_ARGUMENTS }
SELECT replaceRegexpAll(h, '^(ab', 'Z') FROM (SELECT materialize('ab') AS h) SETTINGS optimize_rewrite_regexp_functions = 0; -- { serverError BAD_ARGUMENTS }

-- Valid patterns: the second column is what a single replace gives, which is what the rewrite
-- claims the global replace is equal to, and the row after it is the global replace without the
-- rewrite.
SELECT 'valid patterns';

-- A `]` written first in a character class is a member of it, not the terminator, so `[]a]`
-- matches `]` or `a` and the `^` anchors the match to offset 0.
SELECT replaceRegexpAll(h, '^[]a]b', 'Z'), replaceRegexpOne(h, '^[]a]b', 'Z') FROM (SELECT materialize(']bx]b') AS h);
SELECT replaceRegexpAll(h, '^[]a]b', 'Z') FROM (SELECT materialize(']bx]b') AS h) SETTINGS optimize_rewrite_regexp_functions = 0;

-- The same right after a negating `^`: `[^]a]` matches anything except `]` and `a`.
SELECT replaceRegexpAll(h, '^[^]a]b', 'Z'), replaceRegexpOne(h, '^[^]a]b', 'Z') FROM (SELECT materialize('zbzb') AS h);
SELECT replaceRegexpAll(h, '^[^]a]b', 'Z') FROM (SELECT materialize('zbzb') AS h) SETTINGS optimize_rewrite_regexp_functions = 0;

-- Nested groups: the pass has to find the `)` that closes the outer one.
SELECT replaceRegexpAll(h, '^((a)(b))', 'Z'), replaceRegexpOne(h, '^((a)(b))', 'Z') FROM (SELECT materialize('abab') AS h);
SELECT replaceRegexpAll(h, '^((a)(b))', 'Z') FROM (SELECT materialize('abab') AS h) SETTINGS optimize_rewrite_regexp_functions = 0;

-- `{x}` starts no valid repetition, so re2 reads the braces as literal characters and `^a{x}`
-- matches the four characters `a{x}` at offset 0.
SELECT replaceRegexpAll(h, '^a{x}', 'Z'), replaceRegexpOne(h, '^a{x}', 'Z') FROM (SELECT materialize('a{x}a{x}') AS h);
SELECT replaceRegexpAll(h, '^a{x}', 'Z') FROM (SELECT materialize('a{x}a{x}') AS h) SETTINGS optimize_rewrite_regexp_functions = 0;
