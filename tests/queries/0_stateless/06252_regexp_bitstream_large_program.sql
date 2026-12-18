-- Tags: no-fasttest, no-msan
-- no-fasttest, no-msan: these builds have no embedded compiler.

-- A regular expression whose bit stream program has more than 640 block ops is left to RE2 without compiling it.

SET compile_regular_expressions = 1;
SET compile_regular_expressions_to_bitstreams = 1;
SET min_count_to_compile_regular_expression = 0;
SET use_query_condition_cache = 0;
-- `query_log` has only the `ProfileEvents` of the initiator, not those of other parallel replicas.
SET enable_parallel_replicas = 0;

-- Every row has the required substring `example.org/`. With 25 alternatives the program has 467 block ops, with 100 it has 1419.
DROP TABLE IF EXISTS t_regexp_bitstream_large_program;
CREATE TABLE t_regexp_bitstream_large_program (s String) ENGINE = Memory;
INSERT INTO t_regexp_bitstream_large_program SELECT concat('https://example.org/', ['news', 'maps', 'mail', 'search'][number % 4 + 1], '/', toString(number)) FROM numbers(10000);

SELECT 'small', count() FROM t_regexp_bitstream_large_program WHERE match(s, concat('example\\.org/(?:news|maps|', arrayStringConcat(arrayMap(i -> lower(substring(hex(cityHash64(i)), 1, 7)), range(23)), '|'), ')/[0-9]+$'));
SELECT 'large', count() FROM t_regexp_bitstream_large_program WHERE match(s, concat('example\\.org/(?:news|maps|', arrayStringConcat(arrayMap(i -> lower(substring(hex(cityHash64(i)), 1, 7)), range(98)), '|'), ')/[0-9]+$'));
SELECT 'large (?i)', count() FROM t_regexp_bitstream_large_program WHERE match(s, concat('(?i)example\\.org/(?:news|maps|', arrayStringConcat(arrayMap(i -> lower(substring(hex(cityHash64(i)), 1, 7)), range(98)), '|'), ')/[0-9]+$'));

SYSTEM FLUSH LOGS query_log;

-- Only the small program ran on bit streams. The large ones were not compiled: the case-insensitive one has no required substring for bit streams.
SELECT extract(query, '^SELECT \'([^\']*)\''), ProfileEvents['RegexpBitstreamRows']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query LIKE 'SELECT \'%\', count() FROM t_regexp_bitstream_large_program %'
ORDER BY event_time_microseconds;

SELECT extract(query, '^SELECT \'([^\']*)\''), ProfileEvents['CompileRegexpFunction']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND query LIKE 'SELECT \'large%\', count() FROM t_regexp_bitstream_large_program %'
ORDER BY event_time_microseconds;

DROP TABLE t_regexp_bitstream_large_program;
