-- Tags: no-fasttest, no-msan
-- no-fasttest, no-msan: these builds have no embedded compiler.

-- `match` with the bit stream matcher must agree with RE2.

SET min_count_to_compile_regular_expression = 0;
SET max_block_size = 1024;
SET use_query_condition_cache = 0;
-- The test checks how many rows were searched, and `match` searches the repeated values of a deduplicated column once.
SET deduplicate_strings_on_read = 0;
-- `query_log` has only the `ProfileEvents` of the initiator, not those of other parallel replicas.
SET enable_parallel_replicas = 0;

-- Not sparse, so that `match` gets the empty rows between the others.
DROP TABLE IF EXISTS t_regexp_bitstream;
CREATE TABLE t_regexp_bitstream
(
  id UInt32,
  s String
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1024, ratio_of_defaults_for_sparse_serialization = 1;

-- Rows of up to 12 code points of a small alphabet with multi-byte code points and newlines.
INSERT INTO t_regexp_bitstream SELECT number, arrayStringConcat(arrayMap(x -> ['a', 'b', 'c', 'é', 'ж', '\n', '1', '/', 'K', 'k', 'ab', 'ba'][cityHash64(number, x) % 12 + 1], range(cityHash64(number) % 13))) FROM numbers(3000);

-- Invalid UTF-8.
DROP TABLE IF EXISTS t_regexp_bitstream_invalid_utf8;
CREATE TABLE t_regexp_bitstream_invalid_utf8
(
  id UInt32,
  s String
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1024, ratio_of_defaults_for_sparse_serialization = 1;

INSERT INTO t_regexp_bitstream_invalid_utf8 SELECT number, arrayStringConcat(arrayMap(x -> ['a', 'b', 'x', '/', 'é', 'ж', '😀', unhex('80'), unhex('BF'), unhex('C3'), unhex('E080'), unhex('E08080'), unhex('C0AF'), unhex('EDA080'), unhex('F4908080'), unhex('F09F98'), unhex('FF')][cityHash64(number, x) % 17 + 1], range(cityHash64(number) % 13))) FROM numbers(3000);
SELECT countIf(NOT isValidUTF8(s)) > 1000 FROM t_regexp_bitstream_invalid_utf8;

-- Literals are matched at once at their last byte: not across rows, nor before the column, nor past 64 bytes.
DROP TABLE IF EXISTS t_regexp_bitstream_literals;
CREATE TABLE t_regexp_bitstream_literals
(
  id UInt32,
  s String
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1024, ratio_of_defaults_for_sparse_serialization = 1;

INSERT INTO t_regexp_bitstream_literals SELECT number, arrayStringConcat(arrayMap(x -> ['a', 'b', 'c', 'd', 'ab', 'cd', 'xy', 'z', 'я', 'Я', 'ндекс', 'НДЕКС', repeat('xy', 40)][cityHash64(number, x) % 13 + 1], range(cityHash64(number) % 7))) FROM numbers(3000);

-- Long rows that match early, late or not at all, and short rows.
DROP TABLE IF EXISTS t_regexp_bitstream_long;
CREATE TABLE t_regexp_bitstream_long
(
  id UInt32,
  early String,
  late String,
  none String,
  short String
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1024, ratio_of_defaults_for_sparse_serialization = 1;

INSERT INTO t_regexp_bitstream_long SELECT number, '1' || repeat('x', 4095), repeat('x', 2048) || '2' || repeat('x', 2047), repeat('x', 4096), '1' || repeat('x', 63) FROM numbers(1000);

-- The same queries with RE2 and with bit streams: the two halves of the reference must be the same.
SELECT 'RE2';

SET compile_regular_expressions = 0;

SELECT '-- valid UTF-8';
SELECT 'a.*b', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'a.*b');
SELECT 'a.*b.*c', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'a.*b.*c');
SELECT 'ab|ba', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'ab|ba');
SELECT '^(ab|b)+$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^(ab|b)+$');
SELECT '(?:a|b)*c', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(?:a|b)*c');
SELECT '(ab)+', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(ab)+');
SELECT '(a|b)*1', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(a|b)*1');
SELECT '[a-z]+b', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '[a-z]+b');
SELECT '(?:a+b)+$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(?:a+b)+$');
SELECT '^a?b?$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^a?b?$');
SELECT '^', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^');
SELECT '$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '$');
SELECT '^$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^$');
SELECT 'a*', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'a*');
SELECT '^a*$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^a*$');
SELECT '(?:)', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(?:)');
SELECT 'x?$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'x?$');
SELECT '^/', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^/');
SELECT '/$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '/$');
SELECT '^a|b$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^a|b$');
SELECT '^.$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^.$');
SELECT '^..$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^..$');
SELECT '^.{3}$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^.{3}$');
SELECT '^[^a]$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^[^a]$');
SELECT 'é', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'é');
SELECT '[éж]', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '[éж]');
SELECT '[а-я]+', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '[а-я]+');
SELECT '^[^/]+$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^[^/]+$');
SELECT 'a.b', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'a.b');
SELECT '\\p{Cyrillic}', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '\\p{Cyrillic}');
SELECT '(?i)AB', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(?i)AB');
SELECT '(?i)k', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(?i)k');
SELECT '(?i)[a-c]+1', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(?i)[a-c]+1');
SELECT 'a.b', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'a.b');
SELECT '^\\n', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^\\n');
SELECT '\\n$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '\\n$');
SELECT '[^\\n]+', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '[^\\n]+');
SELECT '^a{2,3}', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^a{2,3}');
SELECT '(?:ab){2}', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(?:ab){2}');
SELECT '[0-9]{1,2}/', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '[0-9]{1,2}/');
SELECT 'a{0}b', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'a{0}b');
SELECT 'xyz(?:a|b)', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'xyz(?:a|b)');
SELECT '-- invalid UTF-8';
SELECT 'a.b', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, 'a.b');
SELECT 'a..b', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, 'a..b');
SELECT 'a.*b', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, 'a.*b');
SELECT 'a.*$', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, 'a.*$');
SELECT '[^a]', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[^a]');
SELECT '[^a]$', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[^a]$');
SELECT 'a[^a-z]+b', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, 'a[^a-z]+b');
SELECT 'a[^/]*/', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, 'a[^/]*/');
SELECT '(?:a.)+b', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '(?:a.)+b');
SELECT '^.$', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '^.$');
SELECT '^..$', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '^..$');
SELECT '^(?:[^a]+|b)$', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '^(?:[^a]+|b)$');
SELECT 'é', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, 'é');
SELECT '[^é]', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[^é]');
SELECT '[а-я]', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[а-я]');
SELECT '[\\x{80}-\\x{10FFFF}]', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[\\x{80}-\\x{10FFFF}]');
SELECT '[\\x{D000}-\\x{E000}]', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[\\x{D000}-\\x{E000}]');
SELECT '[\\x{10000}-\\x{10FFFF}]', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[\\x{10000}-\\x{10FFFF}]');
SELECT '[^\\x{100}]+$', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[^\\x{100}]+$');
SELECT '\\x{FFFD}', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '\\x{FFFD}');
SELECT '\\W+x', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '\\W+x');
SELECT '-- literals';
SELECT 'bc', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, 'bc');
SELECT 'abcd', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, 'abcd');
SELECT 'b[cd]a', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, 'b[cd]a');
SELECT 'ab|cd', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, 'ab|cd');
SELECT '(?i)яндекс', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, '(?i)яндекс');
SELECT '(?i)я.*кс', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, '(?i)я.*кс');
SELECT '^cd', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, '^cd');
SELECT 'cd$', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, 'cd$');
SELECT '(?:xy){40}z', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, '(?:xy){40}z');
SELECT 'y(?:xy){39}x', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, 'y(?:xy){39}x');
SELECT '-- a literal in 1% of the rows';
SELECT 'yandex.*search', count(), sum(number) FROM numbers(3000) WHERE match(concat(if(number % 100 = 0, 'https://yandex.ru/search?q=', 'https://example.org/page?id='), toString(number)), 'yandex.*search');
SELECT '-- nested repeated groups, whose fixpoints must not multiply';
SELECT 'x(?:a(?:b...)*)*y', match(materialize('x' || repeat('ab', 40) || 'y'), concat('x', repeat('(?:a(?:b', 16), repeat(')*', 32), 'y')) SETTINGS max_execution_time = 10;
SELECT '-- 32 loops compile, and more are left to RE2: LLVM takes time quadratic in their number';
SELECT '32 x (?:ab)*c', count() FROM numbers(80) WHERE match(repeat('abc', number % 40), repeat('(?:ab)*c', 32));
SELECT '33 x (?:ab)*c', count() FROM numbers(80) WHERE match(repeat('abc', number % 40), repeat('(?:ab)*c', 33));
SELECT 'x(?:a(?:b...)*)*y 200', match(materialize('x' || repeat('ab', 40) || 'y'), concat('x', repeat('(?:a(?:b', 100), repeat(')*', 200), 'y'));
SELECT '-- NOT match';
SELECT 'NOT a.*b', count() FROM t_regexp_bitstream WHERE NOT match(s, 'a.*b');
SELECT '-- long rows';
SELECT 'early [0-9]', count(), sum(id) FROM t_regexp_bitstream_long WHERE match(early, '[0-9]');
SELECT 'early (?:1|2)x', count(), sum(id) FROM t_regexp_bitstream_long WHERE match(early, '(?:1|2)x');
SELECT 'NOT early [0-9]', count(), sum(id) FROM t_regexp_bitstream_long WHERE NOT match(early, '[0-9]');
SELECT 'late [0-9]', count(), sum(id) FROM t_regexp_bitstream_long WHERE match(late, '[0-9]');
SELECT 'none [0-9]', count(), sum(id) FROM t_regexp_bitstream_long WHERE match(none, '[0-9]');
SELECT 'none x$', count(), sum(id) FROM t_regexp_bitstream_long WHERE match(none, 'x$');
SELECT 'short [0-9]', count(), sum(id) FROM t_regexp_bitstream_long WHERE match(short, '[0-9]');

SELECT 'bit streams';

SET compile_regular_expressions = 1;
SET compile_regular_expressions_to_bitstreams = 1;

SELECT '-- valid UTF-8';
SELECT 'a.*b', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'a.*b');
SELECT 'a.*b.*c', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'a.*b.*c');
SELECT 'ab|ba', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'ab|ba');
SELECT '^(ab|b)+$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^(ab|b)+$');
SELECT '(?:a|b)*c', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(?:a|b)*c') SETTINGS enable_parallel_replicas = 0;
SELECT '(ab)+', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(ab)+');
SELECT '(a|b)*1', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(a|b)*1');
SELECT '[a-z]+b', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '[a-z]+b');
SELECT '(?:a+b)+$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(?:a+b)+$');
SELECT '^a?b?$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^a?b?$');
SELECT '^', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^');
SELECT '$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '$');
SELECT '^$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^$');
SELECT 'a*', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'a*');
SELECT '^a*$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^a*$');
SELECT '(?:)', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(?:)');
SELECT 'x?$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'x?$');
SELECT '^/', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^/');
SELECT '/$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '/$');
SELECT '^a|b$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^a|b$');
SELECT '^.$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^.$');
SELECT '^..$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^..$');
SELECT '^.{3}$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^.{3}$');
SELECT '^[^a]$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^[^a]$');
SELECT 'é', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'é');
SELECT '[éж]', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '[éж]');
SELECT '[а-я]+', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '[а-я]+');
SELECT '^[^/]+$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^[^/]+$');
SELECT 'a.b', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'a.b');
SELECT '\\p{Cyrillic}', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '\\p{Cyrillic}');
SELECT '(?i)AB', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(?i)AB');
SELECT '(?i)k', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(?i)k');
SELECT '(?i)[a-c]+1', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(?i)[a-c]+1');
SELECT 'a.b', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'a.b');
SELECT '^\\n', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^\\n');
SELECT '\\n$', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '\\n$');
SELECT '[^\\n]+', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '[^\\n]+');
SELECT '^a{2,3}', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '^a{2,3}');
SELECT '(?:ab){2}', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '(?:ab){2}');
SELECT '[0-9]{1,2}/', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, '[0-9]{1,2}/');
SELECT 'a{0}b', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'a{0}b');
SELECT 'xyz(?:a|b)', count(), sum(id) FROM t_regexp_bitstream WHERE match(s, 'xyz(?:a|b)') SETTINGS enable_parallel_replicas = 0;
SELECT '-- invalid UTF-8';
SELECT 'a.b', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, 'a.b');
SELECT 'a..b', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, 'a..b');
SELECT 'a.*b', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, 'a.*b');
SELECT 'a.*$', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, 'a.*$');
SELECT '[^a]', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[^a]');
SELECT '[^a]$', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[^a]$');
SELECT 'a[^a-z]+b', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, 'a[^a-z]+b');
SELECT 'a[^/]*/', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, 'a[^/]*/');
SELECT '(?:a.)+b', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '(?:a.)+b');
SELECT '^.$', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '^.$');
SELECT '^..$', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '^..$');
SELECT '^(?:[^a]+|b)$', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '^(?:[^a]+|b)$');
SELECT 'é', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, 'é');
SELECT '[^é]', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[^é]');
SELECT '[а-я]', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[а-я]');
SELECT '[\\x{80}-\\x{10FFFF}]', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[\\x{80}-\\x{10FFFF}]');
SELECT '[\\x{D000}-\\x{E000}]', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[\\x{D000}-\\x{E000}]');
SELECT '[\\x{10000}-\\x{10FFFF}]', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[\\x{10000}-\\x{10FFFF}]');
SELECT '[^\\x{100}]+$', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '[^\\x{100}]+$');
SELECT '\\x{FFFD}', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '\\x{FFFD}');
SELECT '\\W+x', count(), sum(id) FROM t_regexp_bitstream_invalid_utf8 WHERE match(s, '\\W+x');
SELECT '-- literals';
SELECT 'bc', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, 'bc');
SELECT 'abcd', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, 'abcd');
SELECT 'b[cd]a', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, 'b[cd]a');
SELECT 'ab|cd', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, 'ab|cd');
SELECT '(?i)яндекс', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, '(?i)яндекс');
SELECT '(?i)я.*кс', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, '(?i)я.*кс');
SELECT '^cd', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, '^cd');
SELECT 'cd$', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, 'cd$');
SELECT '(?:xy){40}z', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, '(?:xy){40}z');
SELECT 'y(?:xy){39}x', count(), sum(id) FROM t_regexp_bitstream_literals WHERE match(s, 'y(?:xy){39}x');
SELECT '-- a literal in 1% of the rows';
SELECT 'yandex.*search', count(), sum(number) FROM numbers(3000) WHERE match(concat(if(number % 100 = 0, 'https://yandex.ru/search?q=', 'https://example.org/page?id='), toString(number)), 'yandex.*search');
SELECT '-- nested repeated groups, whose fixpoints must not multiply';
SELECT 'x(?:a(?:b...)*)*y', match(materialize('x' || repeat('ab', 40) || 'y'), concat('x', repeat('(?:a(?:b', 16), repeat(')*', 32), 'y')) SETTINGS max_execution_time = 10;
SELECT '-- 32 loops compile, and more are left to RE2: LLVM takes time quadratic in their number';
SELECT '32 x (?:ab)*c', count() FROM numbers(80) WHERE match(repeat('abc', number % 40), repeat('(?:ab)*c', 32));
SELECT '33 x (?:ab)*c', count() FROM numbers(80) WHERE match(repeat('abc', number % 40), repeat('(?:ab)*c', 33));
SELECT 'x(?:a(?:b...)*)*y 200', match(materialize('x' || repeat('ab', 40) || 'y'), concat('x', repeat('(?:a(?:b', 100), repeat(')*', 200), 'y'));
SELECT '-- NOT match';
SELECT 'NOT a.*b', count() FROM t_regexp_bitstream WHERE NOT match(s, 'a.*b');
SELECT '-- long rows';
SELECT 'early [0-9]', count(), sum(id) FROM t_regexp_bitstream_long WHERE match(early, '[0-9]');
SELECT 'early (?:1|2)x', count(), sum(id) FROM t_regexp_bitstream_long WHERE match(early, '(?:1|2)x');
SELECT 'NOT early [0-9]', count(), sum(id) FROM t_regexp_bitstream_long WHERE NOT match(early, '[0-9]');
SELECT 'late [0-9]', count(), sum(id) FROM t_regexp_bitstream_long WHERE match(late, '[0-9]');
SELECT 'none [0-9]', count(), sum(id) FROM t_regexp_bitstream_long WHERE match(none, '[0-9]');
SELECT 'none x$', count(), sum(id) FROM t_regexp_bitstream_long WHERE match(none, 'x$');
SELECT 'short [0-9]', count(), sum(id) FROM t_regexp_bitstream_long WHERE match(short, '[0-9]');

-- The second half searched every row with bit streams, for example those of `(?:a|b)*c`.
-- The checked queries that read a table run without parallel replicas: the `query_log` row of the initiator has no `ProfileEvents` of the other replicas.
SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['RegexpBitstreamRows']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND Settings['compile_regular_expressions_to_bitstreams'] = '1'
    AND (query LIKE 'SELECT \'(?:a|b)*c\'%' OR query LIKE 'SELECT \'32 x (?:ab)*c\'%' OR query LIKE 'SELECT \'x(?:a(?:b...)*)*y\'%')
ORDER BY query;

-- But it left to RE2 the rows of patterns with a literal that no row has, or that 1% of the rows have, and with too many loops.
SELECT ProfileEvents['RegexpBitstreamRows']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND Settings['compile_regular_expressions_to_bitstreams'] = '1'
    AND (query LIKE 'SELECT \'xyz(?:a|b)\'%' OR query LIKE 'SELECT \'yandex.*search\'%' OR query LIKE 'SELECT \'33 x (?:ab)*c\'%' OR query LIKE 'SELECT \'x(?:a(?:b...)*)*y 200\'%')
ORDER BY query;

-- Bit streams left only the long rows that match early: not `x$`, which matches where the sample cuts a row.
SELECT extract(query, '^SELECT \'([^\']*)\''), ProfileEvents['RegexpBitstreamRows']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND Settings['compile_regular_expressions_to_bitstreams'] = '1'
    AND query LIKE 'SELECT \'% t_regexp_bitstream_long WHERE %'
ORDER BY event_time_microseconds;

DROP TABLE t_regexp_bitstream;
DROP TABLE t_regexp_bitstream_invalid_utf8;
DROP TABLE t_regexp_bitstream_literals;
DROP TABLE t_regexp_bitstream_long;
