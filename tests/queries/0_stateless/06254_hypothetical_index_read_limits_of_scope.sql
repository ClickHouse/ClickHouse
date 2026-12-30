-- the index scan obeys the read limits of the subquery that reads the table, as the read does
-- the implicit minmax index of add_minmax_index_for_numeric_columns would already prune the read, so the table opts out

DROP TABLE IF EXISTS t_index_scope;
CREATE TABLE t_index_scope (b UInt64) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_index_scope SELECT number FROM numbers(10000);

CREATE HYPOTHETICAL INDEX i ON t_index_scope (b) TYPE minmax GRANULARITY 1;

-- the subquery may read 500 rows, the scan of the index needs more
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT * FROM (SELECT b FROM t_index_scope WHERE b = 42 SETTINGS max_rows_to_read = 500))
WHERE match(trim(explain), '^(status|empirical_status):');
SELECT count() FROM (EXPLAIN WHATIF SELECT * FROM (SELECT b FROM t_index_scope WHERE b = 42 SETTINGS max_rows_to_read = 500))
WHERE match(trim(explain), '^empirical_reason: The estimate would read \\d+ rows, over max_rows_to_read = 500');

-- the read itself
SELECT * FROM (SELECT b FROM t_index_scope WHERE b = 42 SETTINGS max_rows_to_read = 500); -- { serverError TOO_MANY_ROWS }

-- the subquery may read any number of rows, the query around it 500: the scan obeys both, as the read does
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT * FROM (SELECT b FROM t_index_scope WHERE b = 42 SETTINGS max_rows_to_read = 0) SETTINGS max_rows_to_read = 500)
WHERE match(trim(explain), '^(status|empirical_status):');
SELECT count() FROM (EXPLAIN WHATIF SELECT * FROM (SELECT b FROM t_index_scope WHERE b = 42 SETTINGS max_rows_to_read = 0) SETTINGS max_rows_to_read = 500)
WHERE match(trim(explain), '^empirical_reason: The estimate would read \\d+ rows, over max_rows_to_read = 500');
SELECT * FROM (SELECT b FROM t_index_scope WHERE b = 42 SETTINGS max_rows_to_read = 0) SETTINGS max_rows_to_read = 500; -- { serverError TOO_MANY_ROWS }

-- a byte limit of a scope between them counts too
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT * FROM (SELECT * FROM (SELECT b FROM t_index_scope WHERE b = 42 SETTINGS max_bytes_to_read = 0) SETTINGS max_bytes_to_read = 1, read_overflow_mode = 'break'))
WHERE match(trim(explain), '^(empirical_status|empirical_reason):');

DROP TABLE t_index_scope;
