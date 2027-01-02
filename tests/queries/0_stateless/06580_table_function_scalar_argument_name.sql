-- https://github.com/ClickHouse/ClickHouse/issues/148825
-- A function in an argument of a table function is an ordinary function even if a table function has the same name.
SELECT * FROM values('x String', format('{}', 'values'));
SELECT * FROM format(CSV, 'x String', format('{}', 'format'));
SELECT * FROM url(format('http://127.0.0.1:8123/?query={}', 'SELECT+1'), 'TSV', 'x UInt8');
SELECT count() FROM merge(format('{}', 'system'), '^one$');
SELECT * FROM remote('127.0.0.1', 'system', format('{}', 'one'));
SELECT * FROM cluster(format('{}', 'test_shard_localhost'), system.one);
SELECT * FROM loop(format('{}', 'system'), 'one') LIMIT 1;
SELECT * FROM remote('127.0.0.1', values('x String', format('{}', 'nested')));
-- Where a table function can stand, it is still one.
SELECT count() FROM remote('127.0.0.1', numbers(3));
SELECT count() FROM (SELECT * FROM loop(numbers(3)) LIMIT 4);
SELECT * FROM viewIfPermitted(SELECT 1 AS x ELSE null('x UInt8'));
