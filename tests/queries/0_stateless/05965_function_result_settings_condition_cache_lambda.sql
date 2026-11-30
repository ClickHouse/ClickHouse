-- The query condition cache must tell apart two filters whose lambda bodies capture different values of a result setting: a
-- filter with `format_csv_delimiter = ','` matches no row, and the same filter with `';'` matches every row.

DROP TABLE IF EXISTS t_condition_cache_lambda;

CREATE TABLE t_condition_cache_lambda (a Array(UInt32)) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_condition_cache_lambda SELECT [42] FROM numbers(10);

SET use_query_condition_cache = 1;
SELECT 'comma', count() FROM t_condition_cache_lambda PREWHERE arrayExists(x -> formatRowNoNewline('CSV', x, x) = '42;42', a)
SETTINGS format_csv_delimiter = ',';
SELECT 'semicolon', count() FROM t_condition_cache_lambda PREWHERE arrayExists(x -> formatRowNoNewline('CSV', x, x) = '42;42', a)
SETTINGS format_csv_delimiter = ';';
SELECT 'semicolon without the cache', count() FROM t_condition_cache_lambda
PREWHERE arrayExists(x -> formatRowNoNewline('CSV', x, x) = '42;42', a) SETTINGS format_csv_delimiter = ';', use_query_condition_cache = 0;

DROP TABLE t_condition_cache_lambda;
