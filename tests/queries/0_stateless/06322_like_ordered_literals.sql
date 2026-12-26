-- A LIKE pattern of literals separated by `%`, without `_`, is matched by searching for the literals in order instead of with RE2.
-- Compare it with the same pattern given as a column, which RE2 matches row by row.

DROP TABLE IF EXISTS t_like_literals;
CREATE TABLE t_like_literals (s String) ENGINE = Memory;
INSERT INTO t_like_literals VALUES (''), ('a'), ('b'), ('ab'), ('ba'), ('aba'), ('abba'), ('abab'), ('aa'), ('aaa'), ('aaaa'), ('a\nb'), ('a%b'), ('a_b'), ('a\\b'), ('a\\xb'), ('жaжbж'), ('special requests'), ('requests special'), ('special requests special'), ('a\xFFb'), ('\xFFab'), ('ab\xFF'), ('a\xD0b'), ('a\xD0\xB6b'), ('a\xE0\x80\x80b'), ('a\xED\xA0\x80b'), ('a\xF4\x90\x80\x80b'), ('a\xC0\x80b'), ('a\x80b'), ('a\xF0\x9F\x98\x80b'), ('requests special requests'), ('special requests x'), ('bbabb'), ('abbx'), ('ababa');
-- Rows over a small alphabet, so that the literals overlap and also run across row boundaries. Some bytes are not valid UTF-8:
-- RE2 does not match them with `%` between two literals.
INSERT INTO t_like_literals SELECT arrayStringConcat(arrayMap(j -> ['a', 'b', 'ab', 'ba', 'x', '%', '_', '\\', '\n', 'ж', '\xFF', '\xD0', '\x80'][1 + cityHash64(number, j) % 13], range(cityHash64(number) % 10))) FROM numbers(30000);

SELECT '%a%b%', countIf(s LIKE '%a%b%'), countIf((s LIKE '%a%b%') != (s LIKE materialize('%a%b%'))), countIf((s NOT LIKE '%a%b%') != (s NOT LIKE materialize('%a%b%'))) FROM t_like_literals;
SELECT '%b%a%', countIf(s LIKE '%b%a%'), countIf((s LIKE '%b%a%') != (s LIKE materialize('%b%a%'))), countIf((s NOT LIKE '%b%a%') != (s NOT LIKE materialize('%b%a%'))) FROM t_like_literals;
SELECT '%aa%aa%', countIf(s LIKE '%aa%aa%'), countIf((s LIKE '%aa%aa%') != (s LIKE materialize('%aa%aa%'))), countIf((s NOT LIKE '%aa%aa%') != (s NOT LIKE materialize('%aa%aa%'))) FROM t_like_literals;
SELECT '%ab%ba%', countIf(s LIKE '%ab%ba%'), countIf((s LIKE '%ab%ba%') != (s LIKE materialize('%ab%ba%'))), countIf((s NOT LIKE '%ab%ba%') != (s NOT LIKE materialize('%ab%ba%'))) FROM t_like_literals;
SELECT 'a%b', countIf(s LIKE 'a%b'), countIf((s LIKE 'a%b') != (s LIKE materialize('a%b'))), countIf((s NOT LIKE 'a%b') != (s NOT LIKE materialize('a%b'))) FROM t_like_literals;
SELECT '%a%b', countIf(s LIKE '%a%b'), countIf((s LIKE '%a%b') != (s LIKE materialize('%a%b'))), countIf((s NOT LIKE '%a%b') != (s NOT LIKE materialize('%a%b'))) FROM t_like_literals;
SELECT 'a%b%', countIf(s LIKE 'a%b%'), countIf((s LIKE 'a%b%') != (s LIKE materialize('a%b%'))), countIf((s NOT LIKE 'a%b%') != (s NOT LIKE materialize('a%b%'))) FROM t_like_literals;
SELECT 'ab%ba', countIf(s LIKE 'ab%ba'), countIf((s LIKE 'ab%ba') != (s LIKE materialize('ab%ba'))), countIf((s NOT LIKE 'ab%ba') != (s NOT LIKE materialize('ab%ba'))) FROM t_like_literals;
SELECT 'a%a', countIf(s LIKE 'a%a'), countIf((s LIKE 'a%a') != (s LIKE materialize('a%a'))), countIf((s NOT LIKE 'a%a') != (s NOT LIKE materialize('a%a'))) FROM t_like_literals;
SELECT 'aa%aa', countIf(s LIKE 'aa%aa'), countIf((s LIKE 'aa%aa') != (s LIKE materialize('aa%aa'))), countIf((s NOT LIKE 'aa%aa') != (s NOT LIKE materialize('aa%aa'))) FROM t_like_literals;
SELECT '%%a%%b%%', countIf(s LIKE '%%a%%b%%'), countIf((s LIKE '%%a%%b%%') != (s LIKE materialize('%%a%%b%%'))), countIf((s NOT LIKE '%%a%%b%%') != (s NOT LIKE materialize('%%a%%b%%'))) FROM t_like_literals;
SELECT '%a%a%a%', countIf(s LIKE '%a%a%a%'), countIf((s LIKE '%a%a%a%') != (s LIKE materialize('%a%a%a%'))), countIf((s NOT LIKE '%a%a%a%') != (s NOT LIKE materialize('%a%a%a%'))) FROM t_like_literals;
SELECT 'aba%aba', countIf(s LIKE 'aba%aba'), countIf((s LIKE 'aba%aba') != (s LIKE materialize('aba%aba'))), countIf((s NOT LIKE 'aba%aba') != (s NOT LIKE materialize('aba%aba'))) FROM t_like_literals;
SELECT 'a%%b', countIf(s LIKE 'a%%b'), countIf((s LIKE 'a%%b') != (s LIKE materialize('a%%b'))), countIf((s NOT LIKE 'a%%b') != (s NOT LIKE materialize('a%%b'))) FROM t_like_literals;
SELECT '%a\\%b%', countIf(s LIKE '%a\\%b%'), countIf((s LIKE '%a\\%b%') != (s LIKE materialize('%a\\%b%'))), countIf((s NOT LIKE '%a\\%b%') != (s NOT LIKE materialize('%a\\%b%'))) FROM t_like_literals;
SELECT '%\\%%a%', countIf(s LIKE '%\\%%a%'), countIf((s LIKE '%\\%%a%') != (s LIKE materialize('%\\%%a%'))), countIf((s NOT LIKE '%\\%%a%') != (s NOT LIKE materialize('%\\%%a%'))) FROM t_like_literals;
SELECT '%a%\\_%', countIf(s LIKE '%a%\\_%'), countIf((s LIKE '%a%\\_%') != (s LIKE materialize('%a%\\_%'))), countIf((s NOT LIKE '%a%\\_%') != (s NOT LIKE materialize('%a%\\_%'))) FROM t_like_literals;
SELECT '%\\\\%b%', countIf(s LIKE '%\\\\%b%'), countIf((s LIKE '%\\\\%b%') != (s LIKE materialize('%\\\\%b%'))), countIf((s NOT LIKE '%\\\\%b%') != (s NOT LIKE materialize('%\\\\%b%'))) FROM t_like_literals;
SELECT '%\\x%b%', countIf(s LIKE '%\\x%b%'), countIf((s LIKE '%\\x%b%') != (s LIKE materialize('%\\x%b%'))), countIf((s NOT LIKE '%\\x%b%') != (s NOT LIKE materialize('%\\x%b%'))) FROM t_like_literals;
SELECT '%ж%ж%', countIf(s LIKE '%ж%ж%'), countIf((s LIKE '%ж%ж%') != (s LIKE materialize('%ж%ж%'))), countIf((s NOT LIKE '%ж%ж%') != (s NOT LIKE materialize('%ж%ж%'))) FROM t_like_literals;
SELECT 'ж%b%a%', countIf(s LIKE 'ж%b%a%'), countIf((s LIKE 'ж%b%a%') != (s LIKE materialize('ж%b%a%'))), countIf((s NOT LIKE 'ж%b%a%') != (s NOT LIKE materialize('ж%b%a%'))) FROM t_like_literals;
SELECT '%a\n%b%', countIf(s LIKE '%a\n%b%'), countIf((s LIKE '%a\n%b%') != (s LIKE materialize('%a\n%b%'))), countIf((s NOT LIKE '%a\n%b%') != (s NOT LIKE materialize('%a\n%b%'))) FROM t_like_literals;
SELECT '%a%b%a%b%', countIf(s LIKE '%a%b%a%b%'), countIf((s LIKE '%a%b%a%b%') != (s LIKE materialize('%a%b%a%b%'))), countIf((s NOT LIKE '%a%b%a%b%') != (s NOT LIKE materialize('%a%b%a%b%'))) FROM t_like_literals;
SELECT '%special%requests%', countIf(s LIKE '%special%requests%'), countIf((s LIKE '%special%requests%') != (s LIKE materialize('%special%requests%'))), countIf((s NOT LIKE '%special%requests%') != (s NOT LIKE materialize('%special%requests%'))) FROM t_like_literals;
-- The longest literal is not the first one, and may occur before it.
SELECT '%a%bb%', countIf(s LIKE '%a%bb%'), countIf((s LIKE '%a%bb%') != (s LIKE materialize('%a%bb%'))), countIf((s NOT LIKE '%a%bb%') != (s NOT LIKE materialize('%a%bb%'))) FROM t_like_literals;
SELECT '%b%aba%', countIf(s LIKE '%b%aba%'), countIf((s LIKE '%b%aba%') != (s LIKE materialize('%b%aba%'))), countIf((s NOT LIKE '%b%aba%') != (s NOT LIKE materialize('%b%aba%'))) FROM t_like_literals;
SELECT '%a%bb', countIf(s LIKE '%a%bb'), countIf((s LIKE '%a%bb') != (s LIKE materialize('%a%bb'))), countIf((s NOT LIKE '%a%bb') != (s NOT LIKE materialize('%a%bb'))) FROM t_like_literals;
SELECT '%special%requests', countIf(s LIKE '%special%requests'), countIf((s LIKE '%special%requests') != (s LIKE materialize('%special%requests'))), countIf((s NOT LIKE '%special%requests') != (s NOT LIKE materialize('%special%requests'))) FROM t_like_literals;
-- The pattern is not valid UTF-8, so RE2 reads it as Latin-1.
SELECT 'invalid UTF-8 pattern', countIf(s LIKE '%\xFF%b%'), countIf((s LIKE '%\xFF%b%') != (s LIKE materialize('%\xFF%b%'))), countIf((s NOT LIKE '%\xFF%b%') != (s NOT LIKE materialize('%\xFF%b%'))) FROM t_like_literals;
-- A custom escape character is rewritten to the standard one.
SELECT 'ESCAPE', countIf(s LIKE '%a#%%b%' ESCAPE '#'), countIf((s LIKE '%a#%%b%' ESCAPE '#') != (s LIKE materialize('%a\\%%b%'))), countIf((s NOT LIKE '%a#%%b%' ESCAPE '#') != (s NOT LIKE materialize('%a\\%%b%'))) FROM t_like_literals;

-- Other haystack types.
SELECT countIf((toLowCardinality(s) LIKE '%a%b%') != (s LIKE materialize('%a%b%'))), countIf((toNullable(s) NOT LIKE 'a%b') != (s NOT LIKE materialize('a%b'))) FROM t_like_literals;

-- RE2 matches `%` between two literals only with valid UTF-8, but any bytes before the first literal and after the last one.
SELECT materialize('a\xFFb') LIKE '%a%b', materialize('a\xFFb') LIKE 'a%b%', materialize('\xFFab') LIKE '%a%b', materialize('ab\xFF') LIKE '%a%b%';
-- Byte sequences between two literals that are not valid UTF-8, some of which RE2 still matches with `%`, and a valid 4-byte character.
SELECT hex(s), s LIKE 'a%b', s LIKE '%a%b%' FROM (SELECT arrayJoin(['a\xE0\x80\x80b', 'a\xED\xA0\x80b', 'a\xF4\x90\x80\x80b', 'a\xC0\x80b', 'a\xFFb', 'a\x80b', 'a\xF0\x9F\x98\x80b']) AS s) ORDER BY s;

-- Many rows that only RE2 can decide, then rows that the literal search decides.
DROP TABLE IF EXISTS t_like_literals_invalid;
CREATE TABLE t_like_literals_invalid (s String) ENGINE = Memory;
INSERT INTO t_like_literals_invalid SELECT if(number < 1000, concat('a', '\xFF', toString(number), 'b'), if(number % 2 = 0, concat('a', toString(number), 'b'), concat('b', toString(number), 'a'))) FROM numbers(3000);
SELECT countIf(s LIKE '%a%b%'), countIf((s LIKE '%a%b%') != (s LIKE materialize('%a%b%'))), countIf((s NOT LIKE 'a%b') != (s NOT LIKE materialize('a%b'))) FROM t_like_literals_invalid;

DROP TABLE t_like_literals_invalid;
DROP TABLE t_like_literals;
