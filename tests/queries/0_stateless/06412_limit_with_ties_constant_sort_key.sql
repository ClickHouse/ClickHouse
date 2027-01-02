-- Tags: no-distributed-plan
-- Tag no-distributed-plan: an exchange materializes the constant array and takes all the memory of the server, https://github.com/ClickHouse/ClickHouse/issues/141484

-- LIMIT ... WITH TIES does not compare constant ORDER BY columns: they never end a run of ties.

SELECT count() FROM (SELECT number FROM numbers(100) ORDER BY 'k' LIMIT 5 WITH TIES) SETTINGS max_block_size = 7;
SELECT count() FROM (SELECT number FROM numbers(100) ORDER BY 'k' LIMIT 5 OFFSET 10 WITH TIES) SETTINGS max_block_size = 7;
SELECT x FROM (SELECT intDiv(number, 3) AS x FROM numbers(20)) ORDER BY 'k', x LIMIT 4 WITH TIES SETTINGS max_block_size = 2;
SELECT x FROM (SELECT intDiv(number, 3) AS x FROM numbers(20)) ORDER BY x, [1, 2, 3] LIMIT 4 WITH TIES SETTINGS max_block_size = 2;

SELECT count() FROM (SELECT number FROM numbers(100) ORDER BY 'k' LIMIT 0.1 WITH TIES) SETTINGS max_block_size = 7;
SELECT x FROM (SELECT intDiv(number, 3) AS x FROM numbers(20)) ORDER BY 'k', x LIMIT 0.2 WITH TIES SETTINGS max_block_size = 2;

-- Every row ties on a large constant array: comparing it row by row took minutes and ignored max_execution_time.
SELECT count() FROM (SELECT number, range(65536) AS a FROM numbers(1000000) ORDER BY a LIMIT 1 WITH TIES) SETTINGS max_execution_time = 30;
SELECT count() FROM (SELECT number, range(65536) AS a FROM numbers(1000000) ORDER BY a LIMIT 0.5 WITH TIES) SETTINGS max_execution_time = 30;
