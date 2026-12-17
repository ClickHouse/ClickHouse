-- Regression test for https://github.com/ClickHouse/ClickHouse/issues/56943
-- COLUMNS() should accept a String query parameter as its regexp, including inside a parameterized view.

DROP VIEW IF EXISTS v_06186_ident;
DROP VIEW IF EXISTS v_06186_str;
DROP VIEW IF EXISTS v_06186_apply;
DROP TABLE IF EXISTS users_06186;

CREATE TABLE users_06186 (uid Int16, name String, age Int16) ENGINE = Memory;
INSERT INTO users_06186 VALUES (1231, 'John', 33), (6666, 'Ksenia', 48), (8888, 'Alice', 50);

-- Identifier form already works: guard against regressions.
CREATE VIEW v_06186_ident AS SELECT COLUMNS({col:Identifier}) FROM users_06186;
SELECT * FROM v_06186_ident(col = 'name') ORDER BY name;

-- String (regexp) form inside a parameterized view: the issue.
CREATE VIEW v_06186_str AS SELECT COLUMNS({col:String}) FROM users_06186;
SELECT * FROM v_06186_str(col = 'name') ORDER BY name;
SELECT * FROM v_06186_str(col = '^(name|age)$') ORDER BY name;

-- Same thing outside a view, as a plain query parameter.
SELECT COLUMNS({pat:String}) FROM users_06186 ORDER BY age SETTINGS param_pat = '^ag';

-- APPLY transformer after the parameterized matcher.
CREATE VIEW v_06186_apply AS SELECT COLUMNS({p:String}) APPLY(sum) FROM users_06186;
SELECT * FROM v_06186_apply(p = '^(uid|age)$');

-- Error paths.
SELECT * FROM v_06186_str(col = 'nomatch'); -- { serverError EMPTY_LIST_OF_COLUMNS_QUERIED }
SELECT * FROM v_06186_str(col = '^(?!.*age).*$'); -- { serverError CANNOT_COMPILE_REGEXP }

DROP VIEW v_06186_ident;
DROP VIEW v_06186_str;
DROP VIEW v_06186_apply;
DROP TABLE users_06186;
