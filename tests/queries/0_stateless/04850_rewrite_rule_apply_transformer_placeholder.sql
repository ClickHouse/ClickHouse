-- Tags: no-parallel
-- no-parallel: rewrite rules are global server state

-- The parameter list of `APPLY (func(params))` and the lambda of `APPLY (x -> expr)` are among
-- `IAST::children` (`ASTColumnsApplyTransformer::parameters` / `lambda`), so a `{name:Type}`
-- placeholder there is bound by matching and substituted into the result.
DROP TABLE IF EXISTS tbl_04850;
CREATE TABLE tbl_04850 (x UInt64) ENGINE = Memory;
INSERT INTO tbl_04850 VALUES (7);

-- Placeholder among the parameters of `APPLY func(...)`, source template.
CREATE RULE rule_04850_params AS (SELECT * APPLY quantile({q:Expression}) FROM tbl_04850) REWRITE TO (SELECT {q:Expression} AS level);
-- Placeholder inside the lambda of `APPLY (x -> expr)`, source template.
CREATE RULE rule_04850_lambda AS (SELECT * APPLY (x -> (x + {n:Int})) FROM tbl_04850) REWRITE TO (SELECT {n:Int} * 10);
-- Placeholder inside the lambda of `APPLY (x -> expr)`, result template.
CREATE RULE rule_04850_result AS (SELECT 'apply', {n:Int}) REWRITE TO (SELECT * APPLY (x -> (x + {n:Int})) FROM tbl_04850);

SET query_rules = 'rule_04850_params, rule_04850_lambda, rule_04850_result';
SELECT * APPLY quantile(0.25) FROM tbl_04850;
SELECT * APPLY (x -> (x + 3)) FROM tbl_04850;
SELECT 'apply', 100;
SET query_rules = '';

-- `ALTER RULE` accepts them too.
CREATE RULE rule_04850_ok AS (SELECT 1) REWRITE TO (SELECT 2);
ALTER RULE rule_04850_ok AS (SELECT * APPLY quantile({q:Expression}) FROM tbl_04850) REJECT WITH 'blocked';
SET query_rules = 'rule_04850_ok';
SELECT * APPLY quantile(0.75) FROM tbl_04850; -- { serverError REWRITE_RULE_REJECTION }
SET query_rules = '';

DROP RULE rule_04850_params;
DROP RULE rule_04850_lambda;
DROP RULE rule_04850_result;
DROP RULE rule_04850_ok;

-- Templates with concrete `APPLY` transformers keep working, and the parameters / lambda subtrees
-- participate in matching: a rule for `APPLY quantile(0.9)` must not fire for `quantile(0.5)`,
-- and a rule for one lambda body must not fire for another.

CREATE RULE rule_04850_exact_params AS (SELECT * APPLY quantile(0.9) FROM tbl_04850) REJECT WITH 'blocked';
SET query_rules = 'rule_04850_exact_params';
SELECT * APPLY quantile(0.9) FROM tbl_04850; -- { serverError REWRITE_RULE_REJECTION }
SELECT * APPLY quantile(0.5) FROM tbl_04850;
SET query_rules = '';
DROP RULE rule_04850_exact_params;

CREATE RULE rule_04850_exact_lambda AS (SELECT * APPLY (x -> (x + 1)) FROM tbl_04850) REJECT WITH 'blocked';
SET query_rules = 'rule_04850_exact_lambda';
SELECT * APPLY (x -> (x + 1)) FROM tbl_04850; -- { serverError REWRITE_RULE_REJECTION }
SELECT * APPLY (x -> (x + 2)) FROM tbl_04850;
SET query_rules = '';
DROP RULE rule_04850_exact_lambda;

DROP TABLE tbl_04850;
