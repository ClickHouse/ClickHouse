-- Covers `OptimizeIfWithConstantConditionVisitor`, which `TreeRewriter` runs over a non-SELECT
-- expression (here the expression of a CHECK constraint and of a TTL) while the statement is
-- analysed. It validates the arity of every `if` call, replaces a call whose condition is a
-- constant with the branch that the condition selects, and leaves the call alone when the selected
-- branch cannot hold the alias of the call.
-- Every assertion observes that rewrite: the columns an expression requires are collected after it
-- (`TreeRewriter::analyze` calls `TreeOptimizer::optimizeIf` before `collectUsedColumns`), so a
-- branch the rewrite dropped is no longer required by the expression.
-- Expected behaviour: `if(cond, then, else)` takes exactly three arguments and returns `then` for a
-- non-zero `cond` and `else` for zero
-- (docs/reference/functions/regular-functions/conditional-functions.mdx, "if"); a CHECK constraint
-- is a boolean expression over the columns of the table, a TTL is an expression over them, and
-- neither may contain an alias
-- (docs/reference/statements/create/table.mdx, "CONSTRAINT" and "TTL").

DROP TABLE IF EXISTS t_if_ttl_then;
DROP TABLE IF EXISTS t_if_ttl_else;

-- Any arity other than three is rejected while the expression is analysed, so no table appears.
CREATE TABLE t_if_arity (a UInt8, CONSTRAINT c CHECK if() = 1) ENGINE = Memory; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
CREATE TABLE t_if_arity (a UInt8, CONSTRAINT c CHECK if(1, a) = a) ENGINE = Memory; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
CREATE TABLE t_if_arity (a UInt8, CONSTRAINT c CHECK if(1, a, a + 1, a + 2) = a) ENGINE = Memory; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
EXISTS TABLE t_if_arity;

-- Which branch a constant condition selects, observed on statements that succeed: the columns a
-- TTL expression reads are collected from the rewritten expression, so the column of the dropped
-- branch is not part of the table's TTL any more and can be removed, while the column of the
-- selected branch cannot. The two tables differ only in the condition, and the outcome is mirrored.
CREATE TABLE t_if_ttl_then (d Date, d2 Date, a UInt8) ENGINE = MergeTree ORDER BY a TTL if(1, d, d2);
ALTER TABLE t_if_ttl_then DROP COLUMN d2;
ALTER TABLE t_if_ttl_then DROP COLUMN d; -- { serverError UNKNOWN_IDENTIFIER }
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_if_ttl_then' ORDER BY name;

CREATE TABLE t_if_ttl_else (d Date, d2 Date, a UInt8) ENGINE = MergeTree ORDER BY a TTL if(0, d, d2);
ALTER TABLE t_if_ttl_else DROP COLUMN d;
ALTER TABLE t_if_ttl_else DROP COLUMN d2; -- { serverError UNKNOWN_IDENTIFIER }
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_if_ttl_else' ORDER BY name;

-- The one rule left: a call that carries an alias is rewritten only when the selected branch is an
-- expression that can hold an alias; otherwise the call is left alone. What the three statements
-- below assert is only whether the call was rewritten, which the required columns report in the
-- same way as above. They assert nothing about the alias itself (the alias is rejected later, by
-- the rule that a constraint may not contain one, so each statement fails and no table appears).
-- The first two differ only in the selected branch: the branch that names the column which does
-- not exist is the one that survives the rewrite, so it is reported; in the other case that column
-- has been dropped from the expression and the analysis gets as far as the alias rule.
CREATE TABLE t_if_alias (a UInt8, CONSTRAINT c CHECK (if(1, nosuch, a) AS x) = 1) ENGINE = Memory; -- { serverError UNKNOWN_IDENTIFIER }
CREATE TABLE t_if_alias (a UInt8, CONSTRAINT c CHECK (if(1, a, nosuch) AS x) = 1) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
-- `*` is not an expression that can hold an alias, so this call is left alone even though its
-- condition is constant. Against `if(1, a, nosuch) AS x` above, which differs only in the selected
-- branch, the else branch is therefore still in the expression and the column which does not exist
-- is still required, so the statement fails earlier and with a different error.
CREATE TABLE t_if_alias (a UInt8, CONSTRAINT c CHECK (if(1, *, nosuch) AS x) = 1) ENGINE = Memory; -- { serverError UNKNOWN_IDENTIFIER }
EXISTS TABLE t_if_alias;

DROP TABLE t_if_ttl_then;
DROP TABLE t_if_ttl_else;
