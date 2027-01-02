-- Tags: no-parallel
-- Tag no-parallel: SQL user-defined functions live in a system-global namespace, so two
-- concurrent copies of this test would collide on the same CREATE FUNCTION name.

-- `skip_redundant_aliases_in_udf` makes the SQL-UDF visitor normalize the body of a
-- user-defined function, which replaces every alias reference by the expression it names.
-- Documented in src/Core/Settings.cpp (setting `skip_redundant_aliases_in_udf`):
-- "Redundant aliases are not used (substituted) in user-defined functions in order to
-- simplify it's usage." The body below chains two aliases (`b` names `a`, and `a` names
-- `x * 10`), so the reference to `a` both resolves to an alias and carries an alias of its
-- own -- the "a AS b where a is an alias" case of QueryNormalizer::visit(ASTIdentifier &).
-- The last case is the cyclic-alias rejection of the same branch.

DROP TABLE IF EXISTS t_keep;
DROP TABLE IF EXISTS t_subst;
DROP TABLE IF EXISTS t_cycle;
DROP FUNCTION IF EXISTS udf_alias_subst_chain;
DROP FUNCTION IF EXISTS udf_alias_subst_cycle;

-- Read by the normalizer before it looks an identifier up in the alias map; pinned so that the
-- substitution below does not depend on the session default.
SET prefer_column_name_to_alias = 0;

CREATE FUNCTION udf_alias_subst_chain AS (x) -> ((x * 10 AS a, a AS b, b + 1).3);

SELECT '-- substitution off: the stored body keeps its aliases';
SET skip_redundant_aliases_in_udf = 0;
CREATE TABLE t_keep (a Int32, c Int32 MATERIALIZED udf_alias_subst_chain(a)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_keep VALUES (2);
SELECT a, c FROM t_keep;
SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_keep' AND name = 'c';

SELECT '-- substitution on: each alias reference is replaced by the expression it names';
SET skip_redundant_aliases_in_udf = 1;
CREATE TABLE t_subst (a Int32, c Int32 MATERIALIZED udf_alias_subst_chain(a)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_subst VALUES (2);
SELECT a, c FROM t_subst;
SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_subst' AND name = 'c';

SELECT '-- substitution on: a body whose two aliases name each other is rejected';
CREATE FUNCTION udf_alias_subst_cycle AS (x) -> ((x AS p, p AS x).1);
CREATE TABLE t_cycle (a Int32, c Int32 MATERIALIZED udf_alias_subst_cycle(a)) ENGINE = MergeTree ORDER BY a; -- { serverError CYCLIC_ALIASES }
SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't_cycle';

DROP FUNCTION udf_alias_subst_chain;
DROP FUNCTION udf_alias_subst_cycle;
DROP TABLE t_keep;
DROP TABLE t_subst;
