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

-- The same analysis drives text and n-gram Bloom filter index pruning. The text index uses only the tokens
-- a substring bounds on both sides, so its words have neighbours. A count alone is also what an index that
-- prunes nothing gives, so the granules each index keeps are asserted first.
SET use_skip_indexes = 1;
DROP TABLE IF EXISTS t_regexp_class_range_text;
CREATE TABLE t_regexp_class_range_text (s String, INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_regexp_class_range_text VALUES ('a secret b:]'), ('a public b!'), ('a public b a secret b:]'), ('other');
SELECT extract(explain, 'Granules: [0-9]+/[0-9]+') FROM (
    EXPLAIN indexes = 1 SELECT count() FROM t_regexp_class_range_text WHERE match(s, '^a public b[!-[:]|a secret b:]$')
    SETTINGS use_skip_indexes_on_data_read = 0
) WHERE explain LIKE '%Granules: %/%';
SELECT count() FROM t_regexp_class_range_text WHERE match(s, '^a public b[!-[:]|a secret b:]$') SETTINGS force_data_skipping_indices = 'idx';
DROP TABLE t_regexp_class_range_text;

DROP TABLE IF EXISTS t_regexp_class_range_ngrambf;
CREATE TABLE t_regexp_class_range_ngrambf (s String, INDEX idx s TYPE ngrambf_v1(3, 256, 2, 0) GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_regexp_class_range_ngrambf VALUES ('secret:]'), ('public!'), ('public secret:]'), ('other');
SELECT extract(explain, 'Granules: [0-9]+/[0-9]+') FROM (
    EXPLAIN indexes = 1 SELECT count() FROM t_regexp_class_range_ngrambf WHERE match(s, '^public[!-[:]|secret:]$')
    SETTINGS use_skip_indexes_on_data_read = 0
) WHERE explain LIKE '%Granules: %/%';
SELECT count() FROM t_regexp_class_range_ngrambf WHERE match(s, '^public[!-[:]|secret:]$') SETTINGS force_data_skipping_indices = 'idx';
DROP TABLE t_regexp_class_range_ngrambf;
