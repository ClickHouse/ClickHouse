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

-- A FILTER condition becomes an argument of the aggregate, which keeps its alias.
SELECT formatQuerySingleLine('SELECT count() FILTER (WHERE number > 0 AS p) FROM numbers(3)') AS f, formatQuerySingleLine(f) = f;
SELECT formatQuerySingleLine('SELECT count() FILTER (WHERE number > 0 AS {p:Identifier}) FROM numbers(3)') AS f, formatQuerySingleLine(f) = f;

-- A parametrised alias needs the same parentheses as a plain one for the formatted query to parse back.
SELECT formatQuerySingleLine(q) AS f, formatQuerySingleLine(f) = f FROM (SELECT arrayJoin([
    'SELECT * FROM t JOIN u ON (t.a = u.a AS {p:Identifier})',
    'SELECT [1 AS {p:Identifier}, 2], (1 AS {p:Identifier}, 2)',
    'SELECT x FROM t ORDER BY x WITH FILL INTERPOLATE (y AS (y + 1 AS {p:Identifier}))',
    'ALTER TABLE t DROP PARTITION (1 AS {p:Identifier})',
    'ALTER TABLE t UPDATE c = (1 AS {p:Identifier}) WHERE 1',
    'CREATE TABLE t (a UInt8 DEFAULT (1 AS {p:Identifier}), CONSTRAINT c CHECK (a > 0 AS {p:Identifier})) ENGINE = Memory',
    'SELECT dateDiff((day AS {p:Identifier}), d1, d2)']) AS q);
