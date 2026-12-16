-- The REPLACE column transformer inside an INSERT column list.
-- Behaviour source: docs/reference/statements/insert-into.mdx ("You can also use an expression
-- with column matcher such as `*` and/or modifiers such as APPLY, EXCEPT, REPLACE") and
-- docs/reference/statements/select/replace_modifier.mdx ("Each alias must match a column name
-- from the SELECT * statement ... This modifier does not change the names or order of columns").
-- The cases below are the ones where a replacement does NOT match a column of the expansion:
-- a column that the modifier does not name, an aliased expression left by an earlier APPLY,
-- a matcher that carries no name, a duplicated replacement, and STRICT.

DROP TABLE IF EXISTS t_replace_abc;
DROP TABLE IF EXISTS t_replace_a;

CREATE TABLE t_replace_abc (a UInt8, b UInt8, c UInt8) ENGINE = Memory;
CREATE TABLE t_replace_a (a UInt8) ENGINE = Memory;

-- A replacement that keeps the name of the column leaves the list `(a, b, c)`: `b` and `c`
-- are not named by the modifier and keep their name and their place.
INSERT INTO t_replace_abc (* REPLACE(a AS a)) VALUES (10, 20, 30);
SELECT a, b, c FROM t_replace_abc;

-- A column may be named by at most one replacement.
INSERT INTO t_replace_abc (* REPLACE(1 AS a, 2 AS a)) VALUES (10, 20, 30); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- STRICT demands that every replacement match a column of the expansion; `zz` matches none.
INSERT INTO t_replace_abc (* REPLACE STRICT(a AS zz)) VALUES (10, 20, 30); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
-- With every replacement matched, STRICT accepts the same list as above.
INSERT INTO t_replace_abc (* REPLACE STRICT(a AS a)) VALUES (11, 21, 31);
SELECT a, b, c FROM t_replace_abc ORDER BY a;

-- After a prefixed APPLY the list holds an expression aliased `p_a`, so a replacement of `a`
-- matches nothing and the list no longer names a column of the table.
INSERT INTO t_replace_a (* APPLY(x -> x + 1, 'p_') REPLACE(a AS a)) VALUES (10); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
-- An APPLY without a prefix whose lambda body is a qualified asterisk leaves a matcher in the
-- list; it carries neither a name nor an alias for the replacement to match.
INSERT INTO t_replace_a (* APPLY(x -> t_replace_a.*) REPLACE(a AS a)) VALUES (10); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
-- None of the rejected statements inserted a row.
SELECT count() FROM t_replace_a;

DROP TABLE t_replace_abc;
DROP TABLE t_replace_a;
