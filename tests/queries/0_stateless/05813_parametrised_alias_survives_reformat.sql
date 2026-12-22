-- An alias that is a query parameter, `AS {name:Identifier}`, is kept when a definition is formatted and parsed back.

SELECT formatQuerySingleLine('SELECT number AS {a:Identifier}, (number + 1) AS {b:Identifier} FROM numbers(2) AS {t:Identifier}') AS f, formatQuerySingleLine(f) = f;
SELECT formatQuerySingleLine('SELECT 1 LIMIT AFTER `settings` = 1 AS {p:Identifier}') AS f, formatQuerySingleLine(f) = f;
-- A JSON AST cannot give an alias parameter a type or a name that the SQL grammar rejects or can read as a heredoc.
SELECT formatQueryFromJSON('{"type":"SelectWithUnionQuery","union_mode":"UNION_DEFAULT","is_normalized":false,"list_of_selects":{"type":"ExpressionList","children":[{"type":"SelectQuery","select":{"type":"ExpressionList","children":[{"type":"Literal","value":{"field_type":"UInt64","value":1},"parametrised_alias":{"type":"QueryParameter","name":"a","param_type":"Identifier"}}]}}]}}');
SELECT formatQueryFromJSON('{"type":"SelectWithUnionQuery","union_mode":"UNION_DEFAULT","is_normalized":false,"list_of_selects":{"type":"ExpressionList","children":[{"type":"SelectQuery","select":{"type":"ExpressionList","children":[{"type":"Literal","value":{"field_type":"UInt64","value":1},"parametrised_alias":{"type":"QueryParameter","name":"a","param_type":"UInt8"}}]}}]}}'); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON('{"type":"SelectWithUnionQuery","union_mode":"UNION_DEFAULT","is_normalized":false,"list_of_selects":{"type":"ExpressionList","children":[{"type":"SelectQuery","select":{"type":"ExpressionList","children":[{"type":"Literal","value":{"field_type":"UInt64","value":1},"parametrised_alias":{"type":"QueryParameter","name":"a","param_type":"Identifier","alias":"x"}}]}}]}}'); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON('{"type":"SelectWithUnionQuery","union_mode":"UNION_DEFAULT","is_normalized":false,"list_of_selects":{"type":"ExpressionList","children":[{"type":"SelectQuery","select":{"type":"ExpressionList","children":[{"type":"Literal","value":{"field_type":"UInt64","value":1},"parametrised_alias":{"type":"QueryParameter","name":"a b","param_type":"Identifier"}}]}}]}}'); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON('{"type":"SelectWithUnionQuery","union_mode":"UNION_DEFAULT","is_normalized":false,"list_of_selects":{"type":"ExpressionList","children":[{"type":"SelectQuery","select":{"type":"ExpressionList","children":[{"type":"Literal","value":{"field_type":"UInt64","value":1},"parametrised_alias":{"type":"QueryParameter","name":"a:b","param_type":"Identifier"}}]}}]}}'); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON('{"type":"SelectWithUnionQuery","union_mode":"UNION_DEFAULT","is_normalized":false,"list_of_selects":{"type":"ExpressionList","children":[{"type":"SelectQuery","select":{"type":"ExpressionList","children":[{"type":"Literal","value":{"field_type":"UInt64","value":1},"parametrised_alias":{"type":"QueryParameter","name":"$p$","param_type":"Identifier"}}]}}]}}'); -- { serverError BAD_ARGUMENTS }
SELECT parseQueryToJSON('SELECT 1 AS {$p$:Identifier}'); -- { serverError BAD_ARGUMENTS }
SELECT formatQueryFromJSON(parseQueryToJSON('SELECT 1 AS {$p:Identifier}'));

DROP VIEW IF EXISTS v_alias_param;
DROP VIEW IF EXISTS v_alias_only;
CREATE VIEW v_alias_param AS SELECT number AS {a:Identifier} FROM numbers(2) WHERE number < {n:UInt64};
CREATE VIEW v_alias_only AS SELECT (number + 1) AS {a:Identifier} FROM numbers(2);

SELECT name, arraySort(parameterized_view_parameters), position(create_table_query, '{a:Identifier}') > 0
FROM system.tables WHERE database = currentDatabase() AND name IN ('v_alias_only', 'v_alias_param') ORDER BY name;

SELECT * FROM v_alias_param(a = 'x', n = 5) ORDER BY ALL FORMAT TSVWithNames;
SELECT * FROM v_alias_only(a = 'y') ORDER BY ALL FORMAT TSVWithNames;
SELECT * FROM v_alias_param(n = 5); -- { serverError UNKNOWN_QUERY_PARAMETER }

DETACH TABLE v_alias_param;
ATTACH TABLE v_alias_param;
DETACH TABLE v_alias_only;
ATTACH TABLE v_alias_only;

SELECT * FROM v_alias_param(a = 'x', n = 5) ORDER BY ALL FORMAT TSVWithNames;
SELECT x FROM v_alias_param(a = 'x', n = 5) ORDER BY ALL;
SELECT * FROM v_alias_param(a = 'y', n = 5) ORDER BY ALL FORMAT TSVWithNames;
SELECT * FROM v_alias_only(a = 'y') ORDER BY ALL FORMAT TSVWithNames;

-- A materialized view substitutes the parameter when it is created and stores the resolved alias.
SET param_m = 'z';
DROP TABLE IF EXISTS src_alias;
DROP VIEW IF EXISTS mv_alias;
CREATE TABLE src_alias (number UInt64) ENGINE = Memory;
CREATE MATERIALIZED VIEW mv_alias ENGINE = Memory AS SELECT number AS {m:Identifier} FROM src_alias;
SELECT position(create_table_query, '{m:Identifier}') = 0, position(create_table_query, 'AS z') > 0
FROM system.tables WHERE database = currentDatabase() AND name = 'mv_alias';
DETACH TABLE mv_alias;
ATTACH TABLE mv_alias;
INSERT INTO src_alias VALUES (7);
SELECT z FROM mv_alias;

-- A FILTER condition becomes an argument of the aggregate, which keeps its parametrised alias.
SELECT formatQuerySingleLine('SELECT count() FILTER (WHERE number > 0 AS p) FROM numbers(3)') AS f, formatQuerySingleLine(f) = f;
SELECT formatQuerySingleLine('SELECT count() FILTER (WHERE number > 0 AS {p:Identifier}) FROM numbers(3)') AS f, formatQuerySingleLine(f) = f;
DROP VIEW IF EXISTS v_alias_filter;
CREATE VIEW v_alias_filter AS SELECT count() FILTER (WHERE number > 0 AS {p:Identifier}) AS c FROM numbers(3);
SELECT parameterized_view_parameters, position(create_table_query, 'countIf(number > 0 AS {p:Identifier})') > 0
FROM system.tables WHERE database = currentDatabase() AND name = 'v_alias_filter';
DETACH TABLE v_alias_filter;
ATTACH TABLE v_alias_filter;
SELECT * FROM v_alias_filter(p = 'f');
DROP VIEW v_alias_filter;

-- A parametrised alias needs the same parentheses as a plain one for the formatted query to parse back.
SELECT formatQuerySingleLine(q) AS f, formatQuerySingleLine(f) = f FROM (SELECT arrayJoin([
    'SELECT * FROM t JOIN u ON (t.a = u.a AS {p:Identifier})',
    'SELECT [1 AS {p:Identifier}, 2], (1 AS {p:Identifier}, 2)',
    'SELECT x FROM t ORDER BY x WITH FILL INTERPOLATE (y AS (y + 1 AS {p:Identifier}))',
    'ALTER TABLE t DROP PARTITION (1 AS {p:Identifier})',
    'ALTER TABLE t UPDATE c = (1 AS {p:Identifier}) WHERE 1',
    'CREATE TABLE t (a UInt8 DEFAULT (1 AS {p:Identifier}), CONSTRAINT c CHECK (a > 0 AS {p:Identifier})) ENGINE = Memory']) AS q);

-- CREATE qualifies the table name and expands a common table expression, keeping the alias of the table.
DROP VIEW IF EXISTS v_alias_table;
DROP VIEW IF EXISTS v_alias_cte;
CREATE VIEW v_alias_table AS SELECT t.number FROM src_alias AS {a:Identifier};
CREATE VIEW v_alias_cte AS WITH c AS (SELECT number FROM src_alias) SELECT t.number FROM c AS {a:Identifier};
SELECT name, parameterized_view_parameters, position(create_table_query, '{a:Identifier}') > 0
FROM system.tables WHERE database = currentDatabase() AND name IN ('v_alias_cte', 'v_alias_table') ORDER BY name;
DETACH TABLE v_alias_table;
ATTACH TABLE v_alias_table;
DETACH TABLE v_alias_cte;
ATTACH TABLE v_alias_cte;
SELECT * FROM v_alias_table(a = 't');
SELECT * FROM v_alias_cte(a = 't');
DROP VIEW v_alias_cte;
DROP VIEW v_alias_table;

-- CREATE replaces `currentDatabase()` in the database argument of `merge` with a literal, keeping its alias.
DROP VIEW IF EXISTS v_alias_merge;
CREATE VIEW v_alias_merge AS SELECT 1 AS {a:Identifier} FROM merge((SELECT currentDatabase() AS {b:Identifier}), '^src_alias$');
SELECT parameterized_view_parameters, position(create_table_query, 'AS {b:Identifier}') > 0
FROM system.tables WHERE database = currentDatabase() AND name = 'v_alias_merge';
DROP VIEW v_alias_merge;

-- CREATE qualifies an operand of IN with the database, as in any parameterized view, so it names the table even if the call names the alias after it.
DROP TABLE IF EXISTS vals;
DROP VIEW IF EXISTS v_alias_in;
CREATE TABLE vals (x UInt8) ENGINE = Memory;
INSERT INTO vals VALUES (3);
CREATE VIEW v_alias_in AS WITH [1, 2] AS {a:Identifier} SELECT 1 IN vals AS hit, 3 GLOBAL IN vals AS global_hit;
SELECT hit, global_hit FROM v_alias_in(a = 'vals');
DROP VIEW v_alias_in;
DROP TABLE vals;

-- The division rewrite does not keep the automatic name of an expression with a parametrised alias, so an operand of IN with that name is a table.
DROP TABLE IF EXISTS `divide(number, 2)`;
DROP VIEW IF EXISTS v_alias_division;
CREATE TABLE `divide(number, 2)` (x UInt8) ENGINE = Memory;
INSERT INTO `divide(number, 2)` VALUES (1);
CREATE VIEW v_alias_division AS SELECT divide(number, 2) AS {a:Identifier}, 1 IN `divide(number, 2)` AS hit FROM numbers(4) SETTINGS sql_compatible_division_for_integers = 1;
SELECT position(create_table_query, currentDatabase() || '.`divide(number, 2)`') > 0 FROM system.tables WHERE database = currentDatabase() AND name = 'v_alias_division';
SELECT sum(hit) FROM v_alias_division(a = 'q');
DROP VIEW v_alias_division;
DROP TABLE `divide(number, 2)`;

-- Qualifying a table or dictionary name, and inlining a constant, keep the alias parameter of the replaced name.
DROP VIEW IF EXISTS v_alias_in;
DROP VIEW IF EXISTS v_alias_dict;
DROP VIEW IF EXISTS v_alias_dict_cte;
DROP DICTIONARY IF EXISTS d_alias;
DROP TABLE IF EXISTS src_alias_dict;
CREATE TABLE src_alias_dict (id UInt64, v UInt8) ENGINE = Memory;
INSERT INTO src_alias_dict VALUES (1, 42);
CREATE DICTIONARY d_alias (id UInt64, v UInt8) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'src_alias_dict')) LAYOUT(FLAT()) LIFETIME(0);
CREATE VIEW v_alias_in AS WITH c AS (SELECT 1 AS {a:Identifier}) SELECT 7 IN (src_alias AS {a:Identifier}) AS h, (SELECT count() FROM c) AS n1, (SELECT count() FROM c) AS n2;
CREATE VIEW v_alias_dict AS SELECT dictGet(d_alias AS {a:Identifier}, 'v', 1) AS v;
CREATE VIEW v_alias_dict_cte AS WITH 'd_alias' AS d SELECT dictGet(d AS {a:Identifier}, 'v', 1) AS v;
SELECT name, parameterized_view_parameters FROM system.tables WHERE database = currentDatabase() AND name IN ('v_alias_in', 'v_alias_dict', 'v_alias_dict_cte') ORDER BY name;
DETACH TABLE v_alias_in;
ATTACH TABLE v_alias_in;
DETACH TABLE v_alias_dict;
ATTACH TABLE v_alias_dict;
DETACH TABLE v_alias_dict_cte;
ATTACH TABLE v_alias_dict_cte;
SELECT * FROM v_alias_in(a = 'y');
SELECT * FROM v_alias_dict(a = 'y');
SELECT * FROM v_alias_dict_cte(a = 'y');
DROP VIEW v_alias_dict_cte;
DROP VIEW v_alias_dict;
DROP VIEW v_alias_in;
DROP DICTIONARY d_alias;
DROP TABLE src_alias_dict;

DROP VIEW mv_alias;
DROP TABLE src_alias;
DROP VIEW v_alias_only;
DROP VIEW v_alias_param;

-- With an older `compatibility`, a view whose only parameters are aliases is not parameterized: CREATE substitutes them.
SET param_a = 'from_session';
SET compatibility = '26.12';
DROP VIEW IF EXISTS v_alias_compatibility;
DROP VIEW IF EXISTS v_alias_compatibility_in;
CREATE VIEW v_alias_compatibility AS SELECT 7 AS {a:Identifier};
SELECT parameterized_view_parameters, position(create_table_query, '{a:Identifier}') FROM system.tables WHERE database = currentDatabase() AND name = 'v_alias_compatibility';
SELECT from_session FROM v_alias_compatibility;
CREATE VIEW v_alias_compatibility_in AS WITH [1, 2] AS {a:Identifier} SELECT 1 IN from_session AS hit;
SELECT hit FROM v_alias_compatibility_in;
-- A view with other parameters keeps its alias parameters.
CREATE VIEW v_alias_compatibility_mixed AS SELECT {n:UInt8} AS n, 7 AS {a:Identifier};
DETACH TABLE v_alias_compatibility_mixed;
ATTACH TABLE v_alias_compatibility_mixed;
SELECT parameterized_view_parameters FROM system.tables WHERE database = currentDatabase() AND name = 'v_alias_compatibility_mixed';
SELECT * FROM v_alias_compatibility_mixed(n = 1, a = 'y');
DROP VIEW v_alias_compatibility_mixed;
DROP VIEW v_alias_compatibility_in;
DROP VIEW v_alias_compatibility;

-- Each `PARALLEL WITH` subquery is substituted with its own `SETTINGS`.
DROP VIEW IF EXISTS v_alias_parallel_on;
DROP VIEW IF EXISTS v_alias_parallel_off;
CREATE VIEW v_alias_parallel_on AS SELECT 8 AS {a:Identifier} SETTINGS parameterize_view_by_alias_parameter = 1
PARALLEL WITH
CREATE VIEW v_alias_parallel_off AS SELECT 9 AS {a:Identifier};
SELECT name, parameterized_view_parameters FROM system.tables WHERE database = currentDatabase() AND name LIKE 'v_alias_parallel_%' ORDER BY name;
SELECT x FROM v_alias_parallel_on(a = 'x');
SELECT from_session FROM v_alias_parallel_off;
DROP VIEW v_alias_parallel_off;
DROP VIEW v_alias_parallel_on;

-- So is the statement of `EXECUTE AS`, also each statement of `PARALLEL WITH` in it.
DROP USER IF EXISTS {CLICKHOUSE_DATABASE:Identifier};
CREATE USER {CLICKHOUSE_DATABASE:Identifier};
GRANT CREATE VIEW ON *.* TO {CLICKHOUSE_DATABASE:Identifier};
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} CREATE VIEW v_alias_execute_as AS SELECT 10 AS {a:Identifier} SETTINGS parameterize_view_by_alias_parameter = 1;
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier}
CREATE VIEW v_alias_execute_as_on AS SELECT 11 AS {a:Identifier} SETTINGS parameterize_view_by_alias_parameter = 1
PARALLEL WITH
CREATE VIEW v_alias_execute_as_off AS SELECT 12 AS {a:Identifier};
SELECT name, parameterized_view_parameters FROM system.tables WHERE database = currentDatabase() AND name LIKE 'v_alias_execute_as%' ORDER BY name;
SELECT x FROM v_alias_execute_as(a = 'x');
SELECT x FROM v_alias_execute_as_on(a = 'x');
SELECT from_session FROM v_alias_execute_as_off;
DROP VIEW v_alias_execute_as_off;
DROP VIEW v_alias_execute_as_on;
DROP VIEW v_alias_execute_as;
-- The target user's settings decide, also over the caller's.
ALTER USER {CLICKHOUSE_DATABASE:Identifier} SETTINGS parameterize_view_by_alias_parameter = 1 CONST;
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} CREATE VIEW v_alias_execute_as_target_on AS SELECT 13 AS {a:Identifier};
SELECT parameterized_view_parameters FROM system.tables WHERE database = currentDatabase() AND name = 'v_alias_execute_as_target_on';
SELECT x FROM v_alias_execute_as_target_on(a = 'x');
ALTER USER {CLICKHOUSE_DATABASE:Identifier} SETTINGS parameterize_view_by_alias_parameter = 0 CONST;
SET parameterize_view_by_alias_parameter = 1;
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} CREATE VIEW v_alias_execute_as_target_off AS SELECT 14 AS {a:Identifier};
SELECT parameterized_view_parameters FROM system.tables WHERE database = currentDatabase() AND name = 'v_alias_execute_as_target_off';
SELECT from_session FROM v_alias_execute_as_target_off;
DROP VIEW v_alias_execute_as_target_off;
DROP VIEW v_alias_execute_as_target_on;
DROP USER {CLICKHOUSE_DATABASE:Identifier};
