-- Tags: no-fasttest
-- no-fasttest: needs the `s3` table function.

-- `CREATE TABLE ... AS s3(...)` checks the access to the source for the values of the arguments at the time of
-- the query. The definition is parsed again when the table is attached, with nobody's grants to check, so it has
-- to keep the values, not the expressions. `06171_create_table_as_table_function_stores_evaluated_arguments`
-- has the details for `url`. This is the same for the table functions of object storages.

DROP TABLE IF EXISTS t_s3_evaluated_arguments;
DROP TABLE IF EXISTS t_s3_evaluated_headers;

CREATE TABLE t_s3_evaluated_arguments AS s3(concat('http://localhost:11111/test/', currentDatabase(), '/data.csv'), NOSIGN, 'CSV', 'x String');
CREATE TABLE t_s3_evaluated_headers AS s3(concat('http://localhost:11111/test/', currentDatabase(), '/data.csv'), NOSIGN, 'CSV', 'x String', headers(concat('X-', 'Test') = concat('a', 'b')));

-- Whether the definition has the URL, and whether it still has an expression.
SELECT name, position(create_table_query, concat('http://localhost:11111/test/', currentDatabase(), '/data.csv')) > 0, position(create_table_query, 'concat') > 0
FROM system.tables WHERE database = currentDatabase() AND name IN ('t_s3_evaluated_arguments', 't_s3_evaluated_headers') ORDER BY name;

DETACH TABLE t_s3_evaluated_arguments;
ATTACH TABLE t_s3_evaluated_arguments;
DETACH TABLE t_s3_evaluated_headers;
ATTACH TABLE t_s3_evaluated_headers;

SELECT name, position(create_table_query, concat('http://localhost:11111/test/', currentDatabase(), '/data.csv')) > 0, position(create_table_query, 'concat') > 0
FROM system.tables WHERE database = currentDatabase() AND name IN ('t_s3_evaluated_arguments', 't_s3_evaluated_headers') ORDER BY name;

DROP TABLE t_s3_evaluated_arguments;
DROP TABLE t_s3_evaluated_headers;
