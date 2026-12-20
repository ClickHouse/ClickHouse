-- Tags: no-fasttest, no-msan
-- no-fasttest, no-msan: these builds have no embedded compiler.

-- Alternatives that end or begin with the same pieces are matched by bit streams as one: `match` must agree with RE2.

SET min_count_to_compile_regular_expression = 0;
SET max_block_size = 1024;
SET use_query_condition_cache = 0;
-- The test checks how many rows were searched, and `match` searches the repeated values of a deduplicated column once.
SET deduplicate_strings_on_read = 0;
-- `query_log` has only the `ProfileEvents` of the initiator, not those of other parallel replicas.
SET enable_parallel_replicas = 0;

DROP TABLE IF EXISTS t_regexp_bitstream_alternatives;
CREATE TABLE t_regexp_bitstream_alternatives
(
  id UInt32,
  s String
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 1024, ratio_of_defaults_for_sparse_serialization = 1;

-- Rows of up to 14 pieces with dots, cases, newlines, multi-byte code points and invalid UTF-8.
INSERT INTO t_regexp_bitstream_alternatives SELECT number, arrayStringConcat(arrayMap(x -> ['a', 'b', 'c', 'd', 'x', 'y', 'A', 'k', 'K', '.', 'ru', '74', '/', 'é', 'ж', '\n', 'm', 'chel', '1', unhex('80'), unhex('C3'), unhex('E0A0'), unhex('FF'), 'ab.ru', '.74.ru', 'doctor', 'mail'][cityHash64(number, x) % 27 + 1], range(cityHash64(number) % 15))) FROM numbers(10000);

-- The same queries with RE2 and with bit streams: the two halves of the reference must be the same.
SELECT 'RE2';

SET compile_regular_expressions = 0;

SELECT 'a.ru|bc.ru|.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'a.ru|bc.ru|.ru');
SELECT 'a.74.ru|x.74.ru|chel.ru|m.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'a.74.ru|x.74.ru|chel.ru|m.ru');
SELECT 'ab|cb|db', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'ab|cb|db');
SELECT '(?:a|b)c.d|x.d', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '(?:a|b)c.d|x.d');
SELECT 'a.ru$|b.ru$', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'a.ru$|b.ru$');
SELECT '^a.b|x.b', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '^a.b|x.b');
SELECT '(?i:x.a)|y.a', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '(?i:x.a)|y.a');
SELECT '(?i)x.a|y.a', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '(?i)x.a|y.a');
SELECT '(?i)ak|bk', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '(?i)ak|bk');
SELECT 'é.b|ж.b|.b', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'é.b|ж.b|.b');
SELECT 'a.é|b.é', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'a.é|b.é');
SELECT 'é|aé|bé', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'é|aé|bé');
SELECT '[a-c].b|1.b', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '[a-c].b|1.b');
SELECT '[^a].ru|b[^a].ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '[^a].ru|b[^a].ru');
SELECT '(?:ab|ba).ru|c.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '(?:ab|ba).ru|c.ru');
SELECT 'a(?:b|c).d|x(?:b|c).d', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'a(?:b|c).d|x(?:b|c).d');
SELECT 'x(?:a.ru|b.ru)', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'x(?:a.ru|b.ru)');
SELECT '(?:a.ru|b.ru)+$', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '(?:a.ru|b.ru)+$');
SELECT 'a.*ru|b.*ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'a.*ru|b.*ru');
SELECT '\n.ru|y\n.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '\n.ru|y\n.ru');
SELECT 'ru|a.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'ru|a.ru');
SELECT 'chelyabinsk.74.ru|...|text', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'chelyabinsk.74.ru|doctor.74.ru|transport.74.ru|m.74.ru|//74.ru/|chel.74.ru|afisha.74.ru|diplom.74.ru|chelfin.ru|//chel.ru|chelyabinsk.ru|cheldoctor.ru|//mychel.ru|cheldiplom.ru|74.ru/video|market|poll|mail|conference|consult|contest|tags|feedback|pages|text');
SELECT 'chelfin|chelyabinsk|cheldoctor', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'chelfin|chelyabinsk|cheldoctor');
SELECT 'chel|chelx|chely.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'chel|chelx|chely.ru');
SELECT 'a.bcx|a.bdy|zz', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'a.bcx|a.bdy|zz');
SELECT 'ab.ru|ac.ru|b.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'ab.ru|ac.ru|b.ru');
SELECT 'x(?:a|b(?:c|d.ru))', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'x(?:a|b(?:c|d.ru))');
SELECT '(?i)abx|aby|(?i)abk', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '(?i)abx|aby|(?i)abk');
SELECT 'ab|abc|abcd', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'ab|abc|abcd');
SELECT '//74.ru/|...|transport.74.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '//74.ru/|//chel.ru|//mychel.ru|74.ru/video|afisha.74.ru|chel.74.ru|cheldiplom.ru|cheldoctor.ru|chelfin.ru|chelyabinsk.74.ru|chelyabinsk.ru|conference|consult|contest|diplom.74.ru|doctor.74.ru|feedback|m.74.ru|mail|market|pages|poll|tags|text|transport.74.ru');

SELECT 'bit streams';

SET compile_regular_expressions = 1;
SET compile_regular_expressions_to_bitstreams = 1;

SELECT 'a.ru|bc.ru|.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'a.ru|bc.ru|.ru');
SELECT 'a.74.ru|x.74.ru|chel.ru|m.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'a.74.ru|x.74.ru|chel.ru|m.ru');
SELECT 'ab|cb|db', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'ab|cb|db');
SELECT '(?:a|b)c.d|x.d', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '(?:a|b)c.d|x.d');
SELECT 'a.ru$|b.ru$', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'a.ru$|b.ru$');
SELECT '^a.b|x.b', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '^a.b|x.b');
SELECT '(?i:x.a)|y.a', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '(?i:x.a)|y.a');
SELECT '(?i)x.a|y.a', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '(?i)x.a|y.a');
SELECT '(?i)ak|bk', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '(?i)ak|bk');
SELECT 'é.b|ж.b|.b', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'é.b|ж.b|.b');
SELECT 'a.é|b.é', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'a.é|b.é');
SELECT 'é|aé|bé', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'é|aé|bé');
SELECT '[a-c].b|1.b', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '[a-c].b|1.b');
SELECT '[^a].ru|b[^a].ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '[^a].ru|b[^a].ru');
SELECT '(?:ab|ba).ru|c.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '(?:ab|ba).ru|c.ru');
SELECT 'a(?:b|c).d|x(?:b|c).d', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'a(?:b|c).d|x(?:b|c).d');
SELECT 'x(?:a.ru|b.ru)', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'x(?:a.ru|b.ru)');
SELECT '(?:a.ru|b.ru)+$', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '(?:a.ru|b.ru)+$');
SELECT 'a.*ru|b.*ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'a.*ru|b.*ru');
SELECT '\n.ru|y\n.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '\n.ru|y\n.ru');
SELECT 'ru|a.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'ru|a.ru');
SELECT 'chelyabinsk.74.ru|...|text', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'chelyabinsk.74.ru|doctor.74.ru|transport.74.ru|m.74.ru|//74.ru/|chel.74.ru|afisha.74.ru|diplom.74.ru|chelfin.ru|//chel.ru|chelyabinsk.ru|cheldoctor.ru|//mychel.ru|cheldiplom.ru|74.ru/video|market|poll|mail|conference|consult|contest|tags|feedback|pages|text');
SELECT 'chelfin|chelyabinsk|cheldoctor', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'chelfin|chelyabinsk|cheldoctor');
SELECT 'chel|chelx|chely.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'chel|chelx|chely.ru');
SELECT 'a.bcx|a.bdy|zz', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'a.bcx|a.bdy|zz');
SELECT 'ab.ru|ac.ru|b.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'ab.ru|ac.ru|b.ru');
SELECT 'x(?:a|b(?:c|d.ru))', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'x(?:a|b(?:c|d.ru))');
SELECT '(?i)abx|aby|(?i)abk', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '(?i)abx|aby|(?i)abk');
SELECT 'ab|abc|abcd', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, 'ab|abc|abcd');
SELECT '//74.ru/|...|transport.74.ru', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE match(s, '//74.ru/|//chel.ru|//mychel.ru|74.ru/video|afisha.74.ru|chel.74.ru|cheldiplom.ru|cheldoctor.ru|chelfin.ru|chelyabinsk.74.ru|chelyabinsk.ru|conference|consult|contest|diplom.74.ru|doctor.74.ru|feedback|m.74.ru|mail|market|pages|poll|tags|text|transport.74.ru');

-- The second half searched every row with bit streams.
SYSTEM FLUSH LOGS query_log;
SELECT count(), min(ProfileEvents['RegexpBitstreamRows'])
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND Settings['compile_regular_expressions_to_bitstreams'] = '1'
    AND query LIKE 'SELECT \'%\', count(), sum(id) FROM t_regexp_bitstream_alternatives WHERE %';

-- Alternations nested past the depth limit of bit streams are left to RE2.
-- Under TSan, the analysis of `OptimizedRegularExpression` runs out of stack for these patterns and logs an error.
SET send_logs_level = 'fatal';
SELECT match(materialize('c'), concat(repeat('(', 1000), 'a|b', repeat(')|c', 1000)));
SELECT match(materialize('d'), concat(repeat('(', 2000), 'a|b', repeat(')|c', 2000)));
SELECT match(materialize('xb'), concat(repeat('x(?:', 1100), 'a|b', repeat('|b)', 1100)));

DROP TABLE t_regexp_bitstream_alternatives;
