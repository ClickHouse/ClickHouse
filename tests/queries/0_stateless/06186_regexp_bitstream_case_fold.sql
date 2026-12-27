-- `matchCaseInsensitive` gives the same rows with bit streams as without, though bit streams fold `k` to U+212A KELVIN SIGN, as RE2
-- does, and the search of the required substring of a pattern does not: https://github.com/ClickHouse/ClickHouse/issues/139732

SET compile_regular_expressions = 1, min_count_to_compile_regular_expression = 0;

DROP TABLE IF EXISTS t_regexp_bitstream_case_fold;
CREATE TABLE t_regexp_bitstream_case_fold (name String, s String) ENGINE = Memory;
INSERT INTO t_regexp_bitstream_case_fold VALUES
    ('K', 'Kx'), ('k', 'kx'), ('kelvin', '\xE2\x84\xAAx'), ('S', 'Sx'), ('s', 'sx'), ('long s', '\xC5\xBFx'),
    ('É', 'Éx'), ('é', 'éx'), ('micro', '\xC2\xB5x'), ('Mu', '\xCE\x9Cx'), ('mu', '\xCE\xBCx'), ('x', 'x');

-- Each pattern without and with bit streams; RE2 alone matches the last ones, which have no required substring.
SELECT 'k', arraySort(groupArray(name)) FROM t_regexp_bitstream_case_fold WHERE matchCaseInsensitive(s, 'k') SETTINGS compile_regular_expressions_to_bitstreams = 0;
SELECT 'k', arraySort(groupArray(name)) FROM t_regexp_bitstream_case_fold WHERE matchCaseInsensitive(s, 'k') SETTINGS compile_regular_expressions_to_bitstreams = 1;
SELECT 'kx', arraySort(groupArray(name)) FROM t_regexp_bitstream_case_fold WHERE matchCaseInsensitive(s, 'kx') SETTINGS compile_regular_expressions_to_bitstreams = 0;
SELECT 'kx', arraySort(groupArray(name)) FROM t_regexp_bitstream_case_fold WHERE matchCaseInsensitive(s, 'kx') SETTINGS compile_regular_expressions_to_bitstreams = 1;
SELECT 'NOT s', arraySort(groupArray(name)) FROM t_regexp_bitstream_case_fold WHERE notMatchCaseInsensitive(s, 's') SETTINGS compile_regular_expressions_to_bitstreams = 0;
SELECT 'NOT s', arraySort(groupArray(name)) FROM t_regexp_bitstream_case_fold WHERE notMatchCaseInsensitive(s, 's') SETTINGS compile_regular_expressions_to_bitstreams = 1;
SELECT 'éx', arraySort(groupArray(name)) FROM t_regexp_bitstream_case_fold WHERE matchCaseInsensitive(s, 'éx') SETTINGS compile_regular_expressions_to_bitstreams = 0;
SELECT 'éx', arraySort(groupArray(name)) FROM t_regexp_bitstream_case_fold WHERE matchCaseInsensitive(s, 'éx') SETTINGS compile_regular_expressions_to_bitstreams = 1;
SELECT 'micro x', arraySort(groupArray(name)) FROM t_regexp_bitstream_case_fold WHERE matchCaseInsensitive(s, '\xC2\xB5x') SETTINGS compile_regular_expressions_to_bitstreams = 0;
SELECT 'micro x', arraySort(groupArray(name)) FROM t_regexp_bitstream_case_fold WHERE matchCaseInsensitive(s, '\xC2\xB5x') SETTINGS compile_regular_expressions_to_bitstreams = 1;
SELECT '[k]x', arraySort(groupArray(name)) FROM t_regexp_bitstream_case_fold WHERE matchCaseInsensitive(s, '[k]x') SETTINGS compile_regular_expressions_to_bitstreams = 0;
SELECT '[k]x', arraySort(groupArray(name)) FROM t_regexp_bitstream_case_fold WHERE matchCaseInsensitive(s, '[k]x') SETTINGS compile_regular_expressions_to_bitstreams = 1;
SELECT 'é|k', arraySort(groupArray(name)) FROM t_regexp_bitstream_case_fold WHERE matchCaseInsensitive(s, 'é|k') SETTINGS compile_regular_expressions_to_bitstreams = 0;
SELECT 'é|k', arraySort(groupArray(name)) FROM t_regexp_bitstream_case_fold WHERE matchCaseInsensitive(s, 'é|k') SETTINGS compile_regular_expressions_to_bitstreams = 1;

DROP TABLE t_regexp_bitstream_case_fold;
