-- Rebinding a lambda in `PREWHERE` must preserve the names passed to `tuple` and `formatRowNoNewline`.
CREATE TABLE t_names (a Array(UInt32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_names VALUES ([42]);
SELECT 'named tuple', count() FROM t_names PREWHERE arrayExists(x -> toJSONString(tuple(x)) = '{"x":42}', a)
SETTINGS enable_named_columns_in_function_tuple = 1;
SELECT 'named row', count() FROM t_names PREWHERE arrayExists(x -> formatRowNoNewline('JSONEachRow', x) = '{"x":42}', a);
DROP TABLE t_names;
