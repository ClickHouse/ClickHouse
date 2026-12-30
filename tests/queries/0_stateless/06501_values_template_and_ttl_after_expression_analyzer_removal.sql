-- The right side of `IN` in a TTL names a table, even when a subcolumn has the same name.
DROP TABLE IF EXISTS t_ttl_in_table;
CREATE TABLE t_ttl_in_table (d DateTime, a UInt64, system Tuple(one Array(UInt64))) ENGINE = MergeTree ORDER BY a TTL d DELETE WHERE a IN system.one;
INSERT INTO t_ttl_in_table VALUES ('2000-01-01', 1, tuple([1])), ('2000-01-01', 0, tuple([5]));
OPTIMIZE TABLE t_ttl_in_table FINAL;
SELECT a FROM t_ttl_in_table ORDER BY a;
DROP TABLE t_ttl_in_table;

-- Without such a table, it is the column, and it is read.
DROP TABLE IF EXISTS t_ttl_in_column;
CREATE TABLE t_ttl_in_column (d DateTime, a UInt64, arr_06501 Array(UInt64)) ENGINE = MergeTree ORDER BY a TTL d DELETE WHERE a IN arr_06501;
INSERT INTO t_ttl_in_column VALUES ('2000-01-01', 1, [1]), ('2000-01-01', 2, [5]);
OPTIMIZE TABLE t_ttl_in_column FINAL;
SELECT a FROM t_ttl_in_column ORDER BY a;
DROP TABLE t_ttl_in_column;

-- A computed right side of `IN` keeps the template of `VALUES`.
DROP TABLE IF EXISTS t_values;
CREATE TABLE t_values (a UInt8) ENGINE = Memory;
INSERT INTO t_values SETTINGS input_format_values_interpret_expressions = 0 VALUES (1 IN range(3)), (5 IN range(3));
SELECT a FROM t_values ORDER BY a;
DROP TABLE t_values;

-- A compound alias that nothing refers to keeps its name, which does not name an element of a tuple.
DROP TABLE IF EXISTS t_values_json;
CREATE TABLE t_values_json (s String) ENGINE = Memory;
INSERT INTO t_values_json SETTINGS enable_named_columns_in_function_tuple = 1 VALUES (formatRowNoNewline('JSONCompactEachRow', tuple(toUInt64(true) AS `c.x`)));
SELECT s FROM t_values_json;
DROP TABLE t_values_json;

-- A parameter of a nested lambda shadows the parameter of the outer lambda with the same name.
DROP TABLE IF EXISTS t_values_lambda;
CREATE TABLE t_values_lambda (a Array(Array(UInt64))) ENGINE = Memory;
INSERT INTO t_values_lambda VALUES (arrayMap(z -> c, arrayMap(x -> (arrayMap(x -> x + 1, [toUInt64(1)]) AS c), [1])));
SELECT a FROM t_values_lambda;
DROP TABLE t_values_lambda;

-- The substituted aliases are counted against `max_expanded_ast_elements`. The client parses the data of `VALUES`.
DROP TABLE IF EXISTS t_values_expansion;
CREATE TABLE t_values_expansion (a Array(UInt64)) ENGINE = Memory;
INSERT INTO t_values_expansion SETTINGS input_format_values_interpret_expressions = 0, max_expanded_ast_elements = 1000, async_insert = 0 VALUES
    (arrayMap(z -> c18, arrayMap(x ->
        (toUInt64(1) AS c0)
        + ((c0 + c0) AS c1) + ((c1 + c1) AS c2) + ((c2 + c2) AS c3) + ((c3 + c3) AS c4) + ((c4 + c4) AS c5)
        + ((c5 + c5) AS c6) + ((c6 + c6) AS c7) + ((c7 + c7) AS c8) + ((c8 + c8) AS c9) + ((c9 + c9) AS c10)
        + ((c10 + c10) AS c11) + ((c11 + c11) AS c12) + ((c12 + c12) AS c13) + ((c13 + c13) AS c14)
        + ((c14 + c14) AS c15) + ((c15 + c15) AS c16) + ((c16 + c16) AS c17) + ((c17 + c17) AS c18), [1]))); -- { clientError TOO_BIG_AST }
DROP TABLE t_values_expansion;
