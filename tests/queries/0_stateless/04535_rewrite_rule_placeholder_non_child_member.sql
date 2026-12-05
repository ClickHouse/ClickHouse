-- Tags: no-parallel
-- no-parallel: rule names are global; running in parallel may collide with other tests.

-- The `WHERE` and `LIMIT` of `SHOW TABLES` are among `IAST::children`, so a `{name:Type}`
-- placeholder there is bound by the matcher and substituted into the result like anywhere else.

DROP TABLE IF EXISTS t_04535_a;
DROP TABLE IF EXISTS t_04535_b;
DROP TABLE IF EXISTS t_04535_c;
CREATE TABLE t_04535_a (x Int) ENGINE = Memory;
CREATE TABLE t_04535_b (x Int) ENGINE = Memory;
CREATE TABLE t_04535_c (x Int) ENGINE = Memory;

-- A placeholder in the `LIMIT` of the source template.
CREATE RULE r_limit AS (SHOW TABLES LIKE 't_04535_%' LIMIT {n:Int}) REWRITE TO (SELECT {n:Int} * 100);
-- A placeholder in the `WHERE` of the source template.
CREATE RULE r_where AS (SHOW TABLES WHERE name = {x:String}) REWRITE TO (SELECT concat('matched ', {x:String}));
-- A placeholder in the `LIMIT` of the result template.
CREATE RULE r_result AS (SELECT 'show', {n:Int}) REWRITE TO (SHOW TABLES LIKE 't_04535_%' LIMIT {n:Int});

SET query_rules = 'r_limit, r_where, r_result';
SHOW TABLES LIKE 't_04535_%' LIMIT 7;
SHOW TABLES WHERE name = 't_04535_b';
SELECT 'show', 2;
SET query_rules = '';

-- The same applies to ALTER RULE.
CREATE RULE r_alter AS (SELECT {x:String}) REWRITE TO (SELECT {x:String});
ALTER RULE r_alter AS (SHOW TABLES LIKE 't_04535_%' LIMIT {n:Int}) REWRITE TO (SELECT {n:Int} + 1);
SET query_rules = 'r_alter';
SHOW TABLES LIKE 't_04535_%' LIMIT 41;
SET query_rules = '';

-- The `USING` filter of a row policy is a child too, but the tree hash of the query folds the text of
-- its `FOR` clauses, so a placeholder there can not be bound, and the rule is rejected.
CREATE RULE r_policy AS (CREATE ROW POLICY p ON t USING x = {v:Int}) REWRITE TO (SELECT 1); -- { serverError REWRITE_RULE_UNSUPPORTED_QUERY_PARAMETER_TYPE }
CREATE RULE r_policy_result AS (SELECT {v:Int}) REWRITE TO (CREATE ROW POLICY p ON t USING x = {v:Int}); -- { serverError REWRITE_RULE_UNSUPPORTED_QUERY_PARAMETER_TYPE }

-- A `SHOW` whose `LIMIT` is a literal is accepted.
CREATE RULE r_ok AS (SHOW TABLES LIMIT 5) REWRITE TO (SHOW TABLES LIMIT 10);
SELECT count() FROM system.query_rules WHERE name = 'r_ok';

DROP RULE r_limit;
DROP RULE r_where;
DROP RULE r_result;
DROP RULE r_alter;
DROP RULE r_ok;
DROP TABLE t_04535_a;
DROP TABLE t_04535_b;
DROP TABLE t_04535_c;
