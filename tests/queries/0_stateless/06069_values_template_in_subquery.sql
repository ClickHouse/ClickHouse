-- Random settings limits: execute_exists_as_scalar_subquery=(1, None)
-- An IN or EXISTS subquery inside toInterval* or a lambda, whose arguments the Values expression template keeps as tokens.

-- Otherwise clickhouse-client parses the inline VALUES itself, where the subqueries cannot be analyzed.
SET send_table_structure_on_insert_with_inline_data = 0;

DROP TABLE IF EXISTS t_values_template_subquery;
DROP TABLE IF EXISTS t_values_template_subquery_lambda;
DROP TABLE IF EXISTS t_values_template_subquery_set;
DROP TABLE IF EXISTS t_values_template_subquery_memory;
CREATE TABLE t_values_template_subquery (id UInt8, c0 Int32) ENGINE = Memory;
CREATE TABLE t_values_template_subquery_lambda (id UInt8, a Array(UInt8)) ENGINE = Memory;
CREATE TABLE t_values_template_subquery_set (x UInt8) ENGINE = Set;
CREATE TABLE t_values_template_subquery_memory (x UInt8) ENGINE = Memory;
INSERT INTO t_values_template_subquery_set VALUES (1);
INSERT INTO t_values_template_subquery_memory VALUES (1);

SET input_format_values_deduce_templates_of_expressions = 1;

-- The template alone rejects the subquery: its set is never built.
SET input_format_values_interpret_expressions = 0;
INSERT INTO t_values_template_subquery VALUES (1, toIntervalMonth(1 IN (SELECT 1))); -- { serverError BAD_ARGUMENTS }
INSERT INTO t_values_template_subquery VALUES (2, toIntervalMonth(EXISTS (SELECT 1))); -- { serverError BAD_ARGUMENTS }
SET transform_null_in = 1;
INSERT INTO t_values_template_subquery VALUES (3, toIntervalMonth(1 IN (SELECT 1))); -- { serverError BAD_ARGUMENTS }
SET transform_null_in = 0;
INSERT INTO t_values_template_subquery_lambda VALUES (1, arrayMap(x -> x IN (SELECT 1), [1])); -- { serverError BAD_ARGUMENTS }
INSERT INTO t_values_template_subquery VALUES (9, toIntervalMonth(1 IN {CLICKHOUSE_DATABASE:Identifier}.t_values_template_subquery_memory)); -- { serverError BAD_ARGUMENTS }
-- A scalar subquery, a set of literals and a Set table keep working in the template.
INSERT INTO t_values_template_subquery VALUES (4, toIntervalMonth((SELECT 2)));
INSERT INTO t_values_template_subquery VALUES (5, toIntervalMonth(1 IN (1, 2)));
INSERT INTO t_values_template_subquery VALUES (10, toIntervalMonth(1 IN {CLICKHOUSE_DATABASE:Identifier}.t_values_template_subquery_set));

-- With the fallback enabled, the row is evaluated as with input_format_values_deduce_templates_of_expressions = 0.
SET input_format_values_interpret_expressions = 1;
INSERT INTO t_values_template_subquery VALUES (6, toIntervalMonth(1 IN (SELECT 1))); -- { serverError BAD_ARGUMENTS }
INSERT INTO t_values_template_subquery VALUES (7, toIntervalMonth(EXISTS (SELECT 1)));
SET transform_null_in = 1;
INSERT INTO t_values_template_subquery VALUES (8, toIntervalMonth(1 IN (SELECT 1))); -- { serverError BAD_ARGUMENTS }
SET transform_null_in = 0;
INSERT INTO t_values_template_subquery_lambda VALUES (2, arrayMap(x -> x IN (SELECT 1), [1])); -- { serverError BAD_ARGUMENTS }

SELECT id, c0 FROM t_values_template_subquery ORDER BY id;
SELECT count() FROM t_values_template_subquery_lambda;

DROP TABLE t_values_template_subquery;
DROP TABLE t_values_template_subquery_lambda;
DROP TABLE t_values_template_subquery_set;
DROP TABLE t_values_template_subquery_memory;
