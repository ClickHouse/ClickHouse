-- Expressions in `Values` data are interpreted only in a context with a user.

-- The query of a user.
SELECT * FROM format(Values, 'x UInt64', '(1 + 1)');

-- `SQL SECURITY DEFINER`: the view runs as its definer.
CREATE VIEW v_definer SQL SECURITY DEFINER AS SELECT * FROM format(Values, 'x UInt64', '(2 + 2)');
SELECT * FROM v_definer;

-- `SQL SECURITY NONE`: the view runs without a user, so only literals are accepted.
CREATE VIEW v_none SQL SECURITY NONE AS SELECT * FROM format(Values, 'x UInt64', '(3 + 3)');
SELECT * FROM v_none; -- { serverError INCORRECT_DATA }

CREATE VIEW v_none_literal SQL SECURITY NONE AS SELECT * FROM format(Values, 'x UInt64', '(4)');
SELECT * FROM v_none_literal;

-- The storage of a table created from a table function reads the data without a user.
CREATE TABLE t_as_format AS format(Values, 'x UInt64', '(5 + 5)');
SELECT * FROM t_as_format; -- { serverError INCORRECT_DATA }

DROP TABLE t_as_format;
DROP VIEW v_none_literal;
DROP VIEW v_none;
DROP VIEW v_definer;
