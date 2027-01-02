-- Tags: no-fasttest
-- no-fasttest: the fast test build has no drain3

SET enable_drain_patterns_function = 1;

DROP TABLE IF EXISTS logs;
DROP TABLE IF EXISTS states;
DROP TABLE IF EXISTS states_if;
DROP TABLE IF EXISTS logs_sparse;
DROP TABLE IF EXISTS logs_full;

-- Every kind of message has its own number of words, so the patterns do not depend on the order of the rows.
CREATE TABLE logs (id UInt64, service String, message String) ENGINE = MergeTree ORDER BY id;
INSERT INTO logs SELECT
    number,
    number % 3 = 0 ? 'db' : 'web',
    multiIf(
        number % 10 < 4, 'Cache miss ' || number,
        number % 10 < 7, 'Worker ' || number || ' started successfully',
        number % 10 < 9, 'Request ' || number || ' finished in ' || number % 7 || 'ms',
        'User user' || number || ' logged in from 10.0.0.' || number % 200)
FROM numbers(10000);

SELECT '-- Patterns and counts';
SELECT arrayJoin(arrayMap(p -> (p.pattern, p.count), drainPatterns(message))) FROM logs;
SELECT toTypeName(r), arrayAll(p -> p.sample LIKE replaceAll(p.pattern, '<*>', '%'), r) FROM (SELECT drainPatterns(message) AS r FROM logs);

SELECT '-- GROUP BY, combinators and types';
SELECT service, arrayMap(p -> (p.pattern, p.count), drainPatterns(message)) FROM logs GROUP BY service ORDER BY service;
SELECT arrayMap(p -> (p.pattern, p.count), drainPatternsIf(message, id % 10 < 7)) FROM logs;
SELECT arrayMap(p -> (p.pattern, p.count), drainPatterns(id % 10 < 7 ? message : NULL)) FROM logs;
SELECT arrayMap(p -> (p.pattern, p.count), drainPatterns(toLowCardinality(message))) FROM logs WHERE id % 10 < 7;
SELECT drainPatterns(message) FROM logs WHERE id > 10000;

SELECT '-- Parameters';
SELECT arrayReduce('drainPatterns(1)', ['disk 1 is full', 'disk 2 is full', 'reboot']);
SELECT arrayReduce('drainPatterns(10, 0.4)', ['disk 1 is full', 'disk 2 is full']).pattern;
SELECT arrayReduce('drainPatterns(10, 1)', ['disk 1 is full', 'disk 2 is full']).pattern;
SELECT arrayReduce('drainPatterns(10, 0.4)', ['user=alice,id=1', 'user=bob,id=2']).pattern;
SELECT arrayReduce('drainPatterns(10, 0.4, \'=,\')', ['user=alice,id=1', 'user=bob,id=2']).pattern;
SELECT arrayReduce('drainPatterns(10, 0.4, \'\', 4)', ['alice has left', 'bob has left']).pattern;
SELECT arrayReduce('drainPatterns(10, 0.4, \'\', 3)', ['alice has left', 'bob has left']).pattern;

SELECT drainPatterns(0)('a'); -- { serverError BAD_ARGUMENTS }
SELECT drainPatterns(10001)('a'); -- { serverError BAD_ARGUMENTS }
SELECT drainPatterns(-1)('a'); -- { serverError BAD_ARGUMENTS }
SELECT drainPatterns(10, -0.1)('a'); -- { serverError BAD_ARGUMENTS }
SELECT drainPatterns(10, 1.1)('a'); -- { serverError BAD_ARGUMENTS }
SELECT drainPatterns(10, nan)('a'); -- { serverError BAD_ARGUMENTS }
SELECT drainPatterns(10, '0.4')('a'); -- { serverError BAD_ARGUMENTS }
SELECT drainPatterns(10, 0.4, 1)('a'); -- { serverError BAD_ARGUMENTS }
SELECT drainPatterns(10, 0.4, 'é')('a'); -- { serverError BAD_ARGUMENTS }
SELECT drainPatterns(10, 0.4, repeat('=', 129))('a'); -- { serverError BAD_ARGUMENTS }
SELECT drainPatterns(10, 0.4, '', 2)('a'); -- { serverError BAD_ARGUMENTS }
SELECT drainPatterns(10, 0.4, '', 17)('a'); -- { serverError BAD_ARGUMENTS }
SELECT drainPatterns(10, 0.4, '', 4, 5)('a'); -- { serverError TOO_MANY_ARGUMENTS_FOR_FUNCTION }
SELECT drainPatterns(1); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT drainPatterns('a', 'b'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

SELECT '-- A frequent pattern is kept when many rare ones follow it';
SELECT length(r), r[1].pattern, r[1].count
FROM
(
    SELECT drainPatterns(5)(number < 1000 ? 'Connected to host ' || number : hex(sipHash64(number, 1)) || ' ' || hex(sipHash64(number, 2))) AS r
    FROM numbers(3500)
    SETTINGS max_threads = 1
);

SELECT '-- There are 2501 patterns: the rarest are dropped from the state, unless max_patterns is larger';
SELECT length(finalizeAggregation(CAST(CAST(drainPatternsState(message), 'String'), 'AggregateFunction(drainPatterns(10000), String)'))) < 2000, length(drainPatterns(3000)(message))
FROM (SELECT number < 1000 ? 'Connected to host ' || number : hex(sipHash64(number, 1)) || ' ' || hex(sipHash64(number, 2)) AS message FROM numbers(3500))
SETTINGS max_threads = 1;

SELECT '-- A small max_patterns finds a frequent pattern when rare ones come between its rows';
SELECT drainPatterns(1)(number % 10 = 9 ? 'Connected to host ' || number : hex(sipHash64(number, 1)) || ' ' || hex(sipHash64(number, 2)))
FROM numbers(3500)
SETTINGS max_threads = 1;

SELECT '-- States';
CREATE TABLE states (service String, state AggregateFunction(drainPatterns, String)) ENGINE = AggregatingMergeTree ORDER BY service;
INSERT INTO states SELECT service, drainPatternsState(message) FROM logs WHERE id < 3000 GROUP BY service;
INSERT INTO states SELECT service, drainPatternsState(message) FROM logs WHERE id >= 3000 AND id < 6000 GROUP BY service;
INSERT INTO states SELECT service, drainPatternsState(message) FROM logs WHERE id >= 6000 GROUP BY service;
SELECT arrayJoin(arrayMap(p -> (p.pattern, p.count), drainPatternsMerge(state))) FROM states;
OPTIMIZE TABLE states FINAL;
SELECT service, arrayMap(p -> (p.pattern, p.count), finalizeAggregation(state)) FROM states ORDER BY service;
SELECT arrayJoin(arrayMap(p -> (p.pattern, p.count), drainPatterns(message))) FROM remote('127.0.0.{1,2}', currentDatabase(), logs);

SELECT arrayReduce('drainPatternsMerge', [arrayReduce('drainPatternsState', ['disk 1 is full']), arrayReduce('drainPatternsState', ['reboot', 'disk 2 is full'])]);

-- Reading a state does not match its patterns again: with the lower threshold they would become one.
SELECT finalizeAggregation(CAST(CAST(arrayReduce('drainPatternsState(10, 1)', ['disk 1 is full', 'disk 2 is full']), 'String'), 'AggregateFunction(drainPatterns(10, 0.4), String)'));

SELECT CAST(unhex('D10F'), 'AggregateFunction(drainPatterns(1), String)'); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT CAST(unhex('01818010'), 'AggregateFunction(drainPatterns(1), String)'); -- { serverError TOO_LARGE_STRING_SIZE }
SELECT CAST(unhex('010161'), 'AggregateFunction(drainPatterns(1), String)'); -- { serverError ATTEMPT_TO_READ_AFTER_EOF }
-- A damaged state that can be read, but its pattern is not valid UTF-8 and gets too long when it is merged.
SELECT length(finalizeAggregation(CAST(unhex('01808010') || repeat('\xFF', 262144) || unhex('0100'), 'AggregateFunction(drainPatterns, String)')));
SELECT arrayReduce('drainPatternsMerge', [CAST(unhex('01808010') || repeat('\xFF', 262144) || unhex('0100'), 'AggregateFunction(drainPatterns, String)'), arrayReduce('drainPatternsState', ['a'])]); -- { serverError TOO_LARGE_STRING_SIZE }

SELECT '-- Sparse columns';
CREATE TABLE logs_sparse (id UInt64, message String) ENGINE = MergeTree ORDER BY id SETTINGS ratio_of_defaults_for_sparse_serialization = 0.1;
CREATE TABLE logs_full (id UInt64, message String) ENGINE = MergeTree ORDER BY id SETTINGS ratio_of_defaults_for_sparse_serialization = 1;
INSERT INTO logs_sparse SELECT number, number % 2 ? '' : repeat('word ', 1 + sipHash64(number) % 40) FROM numbers(1000);
INSERT INTO logs_full SELECT id, message FROM logs_sparse;
OPTIMIZE TABLE logs_sparse FINAL;
OPTIMIZE TABLE logs_full FINAL;
SELECT table, serialization_kind FROM system.parts_columns WHERE database = currentDatabase() AND table LIKE 'logs\_%' AND column = 'message' AND active ORDER BY table;
-- A state has the patterns in the order in which they were found.
SELECT (SELECT CAST(drainPatternsState(message), 'String') FROM logs_sparse) = (SELECT CAST(drainPatternsState(message), 'String') FROM logs_full) SETTINGS max_threads = 1, max_parallel_replicas = 1;

SELECT '-- Bytes';
SELECT arrayReduce('drainPatterns', ['', '  \t\n']);
SELECT arrayMap(p -> (hex(p.pattern), p.count, hex(p.sample)), arrayReduce('drainPatterns', ['a \xFF b']));
SELECT arrayMap(p -> (hex(p.pattern), p.count, hex(p.sample)), arrayReduce('drainPatterns', ['\xF4\x8F\xBF\xBF', '\xF4\x8F\xBF\xBF']));
SELECT arrayReduce('drainPatterns', ['price <*> USD']);
SELECT arrayMap(p -> (p.pattern, p.count), arrayReduce('drainPatternsMerge(10, 0.4, \'<>*\')', arrayMap(x -> arrayReduce('drainPatternsState(10, 0.4, \'<>*\')', ['price ' || x || ' USD', 'price 0 USD']), ['1', '2'])));
SELECT arrayMap(p -> (length(p.pattern), length(p.sample), isValidUTF8(p.sample)), arrayReduce('drainPatterns', ['a' || repeat('é', 100000)]));

SELECT '-- The setting';
CREATE TABLE states_if (state AggregateFunction(drainPatternsIf, String, UInt8)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO states_if SELECT drainPatternsIfState(message, 1) FROM logs;
INSERT INTO states SELECT service, drainPatternsState(message) FROM logs GROUP BY service;

SET enable_drain_patterns_function = 0;
SELECT drainPatterns(message) FROM logs; -- { serverError SUPPORT_IS_DISABLED }
SELECT drainPatternsState(message) FROM logs FORMAT Null; -- { serverError SUPPORT_IS_DISABLED }
SELECT arrayReduce('drainPatterns', ['a']); -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE states_new (state AggregateFunction(drainPatterns, String)) ENGINE = Memory; -- { serverError SUPPORT_IS_DISABLED }
SELECT drainPatternsMerge(state) FROM states; -- { serverError SUPPORT_IS_DISABLED }
SELECT drainPatternsMergeState(state) FROM states FORMAT Null; -- { serverError SUPPORT_IS_DISABLED }
SELECT drainPatternsIfMerge(state) FROM states_if; -- { serverError SUPPORT_IS_DISABLED }
SELECT arrayReduce('drainPatternsMerge', [state]) FROM states; -- { serverError SUPPORT_IS_DISABLED }

-- Stored states can still be read and merged in the background.
OPTIMIZE TABLE states FINAL;
SELECT service, arrayMap(p -> (p.pattern, p.count), finalizeAggregation(state)) FROM states ORDER BY service;

DROP TABLE logs;
DROP TABLE states;
DROP TABLE states_if;
DROP TABLE logs_sparse;
DROP TABLE logs_full;
