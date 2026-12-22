-- A lambda named like `currentDatabase` is called instead of the function, so the database of the view
-- must not be substituted for it in the arguments of the `merge` table function.

DROP TABLE IF EXISTS one;
DROP VIEW IF EXISTS v_lambda;
DROP VIEW IF EXISTS v_lambda_subquery;
DROP VIEW IF EXISTS v_not_lambda;

-- `system.one` has 0, the table in the current database has 1.
CREATE TABLE one (dummy UInt8) ENGINE = Memory;
INSERT INTO one VALUES (1);

WITH (() -> 'system') AS current_schema SELECT * FROM merge(current_schema(), '^one$');

CREATE VIEW v_lambda AS WITH (() -> 'system') AS current_schema SELECT * FROM merge(current_schema(), '^one$');
SELECT * FROM v_lambda;

CREATE VIEW v_lambda_subquery AS WITH (() -> 'system') AS current_schema SELECT * FROM (SELECT * FROM merge(current_schema(), '^one$'));
SELECT * FROM v_lambda_subquery;

-- An alias of an expression that is not a lambda does not hide the function.
CREATE VIEW v_not_lambda AS WITH 'system' AS current_schema SELECT * FROM merge(current_schema(), '^one$');
SELECT * FROM v_not_lambda;

DROP VIEW v_lambda;
DROP VIEW v_lambda_subquery;
DROP VIEW v_not_lambda;
DROP TABLE one;
