-- re2 reads the upper bound of a range as one character, so the `[` in `[!-[:]` is a member, not a named class.
SET compile_regular_expressions = 0;

SELECT match(materialize('secret:]'), '^public[!-[:]|secret:]$'), match(materialize('public secret:]'), '^public[!-[:]|secret:]$'), match(materialize('other'), '^public[!-[:]|secret:]$');
SELECT match(materialize('secret]'), '^public[!-[:alpha:]|secret]$'), extract(materialize('secret:]'), '^public[!-[:]|secret:]$');
SELECT match(materialize('q:]'), 'abc[0-[:]]|q:]'), countMatches(materialize('q:]'), 'abc[0-[:]]|q:]'), match(materialize('abc0]'), 'abc[0-[:]]|q:]'), match(materialize('abc0'), 'abc[0-[:]]|q:]');

-- An escape as the lower bound, and a range that starts with a first `-`.
SELECT match(materialize('secret:]'), '^public[\\x21-[:]|secret:]$');
SELECT match(materialize('xyz]'), 'abcd[--[:alpha:]|xyz]');

-- A leading `]` can start a range.
SELECT match(materialize('x'), 'abcd[]-a-[:digit:](]|x'), match(materialize('abcd('), 'abcd[]-a-[:digit:](]|x');

-- No range starts after a completed range, a named class or a Perl class: `[:alpha:]` is a named class there.
SELECT match(materialize('xbcd'), '[a-b-[:alpha:]]bcd'), match(materialize('xbcd'), '[\\d-[:alpha:]]bcd'), match(materialize('xbcd'), '[\\pN-[:alpha:]]bcd'), match(materialize('xbcd'), '[[:digit:]-[:alpha:]]bcd'), match(materialize('xbcd'), '[a-é-[:alpha:]]bcd'), match(materialize('bcd'), '[a-b-[:alpha:]]bcd');

-- re2 reads a pattern that is not valid UTF-8 in Latin-1, byte by byte; an encoded surrogate is still UTF-8 for it.
SELECT match(materialize('ahello'), concat('[a-', 'é', '-', unhex('FF'), '-[:alpha:]]hello')), match(materialize(concat('secret:]', unhex('FF'))), concat('^public[!-[:]|secret:]', unhex('FF'), '$')), match(materialize('xbcd'), concat('[a-', unhex('EDA080'), '-[:alpha:]]bcd'));

DROP TABLE IF EXISTS t_regexp_class_range;
CREATE TABLE t_regexp_class_range (s String) ENGINE = MergeTree ORDER BY s;
INSERT INTO t_regexp_class_range VALUES ('secret:]'), ('public!'), ('public secret:]'), ('other');
SELECT count() FROM t_regexp_class_range WHERE match(s, '^public[!-[:]|secret:]$');
SELECT countIf(NOT match(s, '^public[!-[:]|secret:]$')) FROM t_regexp_class_range;
SELECT count() FROM t_regexp_class_range WHERE match(s, concat('^public[!-[', materialize(':]|secret:]$')));
DROP TABLE t_regexp_class_range;

SELECT replaceRegexpAll(materialize('[x:]'), '^[!-[:]|x:]', 'Z');
SELECT replaceRegexpAll(materialize('[x:]'), '^[!-[:]|x:]', 'Z') SETTINGS optimize_rewrite_regexp_functions = 0;
SELECT countMatches(materialize('[x:]'), '^[!-[:]|x:]');
