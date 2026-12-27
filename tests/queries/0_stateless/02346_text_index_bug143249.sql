-- The text index rewrite keeps the names of the expressions containing a text-search function.

DROP TABLE IF EXISTS logs;
DROP TABLE IF EXISTS tab;

CREATE TABLE logs (ts DateTime, body String, reason String, INDEX idx body TYPE text(tokenizer = 'splitByNonAlpha'))
ENGINE = MergeTree ORDER BY ts;
INSERT INTO logs SELECT toDateTime('2026-12-01 00:00:00') + number, if(number % 2, 'cache used', 'job skipped'), 'r' || toString(number % 3) FROM numbers(100);

CREATE TABLE tab (id UInt32, s String, INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s)))
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab VALUES (1, 'xyz'), (2, 'Hello World'), (3, 'foo');

SELECT 'GROUP BY with WHERE';
SELECT if(hasAllTokens(body, 'used'), 'used', reason) AS r, count() FROM logs WHERE ts > '2026-12-01 00:00:10' GROUP BY r ORDER BY r;

SELECT 'Unmerged expressions';
SELECT if(hasAllTokens(body, 'used'), 'used', reason) FROM logs ORDER BY ts LIMIT 3 SETTINGS query_plan_merge_expressions = 0;

SELECT 'ORDER BY with WHERE';
SELECT ts FROM logs WHERE ts > '2026-12-01 00:00:10' ORDER BY if(hasAnyTokens(body, 'used'), reason, 'z'), ts LIMIT 3;

SELECT 'Aggregate function argument with WHERE';
SELECT sum(if(hasPhrase(body, 'cache used'), length(reason), 0)) FROM logs WHERE ts > '2026-12-01 00:00:10';
SELECT countIf(hasToken(body, 'used') AND reason = 'r1') FROM logs WHERE ts > '2026-12-01 00:00:10';

SELECT 'Tuple with WHERE';
SELECT arraySort(groupArray((id, hasAnyTokens(s, 'HELLO')))) FROM tab WHERE id > 0;

SELECT 'Window function with WHERE';
SELECT id, sum(hasAnyTokens(s, 'HELLO') + id) OVER () FROM tab WHERE id > 0 ORDER BY id;

SELECT 'Preprocessor, unmerged expressions';
SELECT id, concat(s, toString(hasAllTokens(s, 'HELLO WORLD'))) FROM tab ORDER BY id SETTINGS query_plan_merge_expressions = 0;

SELECT 'Lambda';
SELECT arrayMap(x -> concat(x, toString(hasAllTokens(body, 'used'))), [reason]) AS r, count() FROM logs GROUP BY r ORDER BY r;

SELECT 'Shared subexpression with WHERE';
SELECT id, (id, hasAnyTokens(s, 'HELLO')) AS a, (a, id, a) FROM tab WHERE id > 0 ORDER BY id;

DROP TABLE logs;
DROP TABLE tab;
