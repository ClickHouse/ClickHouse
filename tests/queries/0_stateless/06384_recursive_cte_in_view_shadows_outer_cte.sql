-- A recursive member of a recursive CTE reads the working table under the name of the CTE, even when an
-- enclosing query declares a CTE of the same name. A view has to resolve the name the same way as the query
-- it was created from: each case prints the result of the query and then of the view.

SET enable_analyzer = 1;

SELECT 'an enclosing query declares the name of the recursive CTE';
WITH src AS (SELECT 100 AS id)
SELECT id FROM (WITH RECURSIVE src AS (SELECT 1 AS id UNION ALL SELECT id + 1 FROM src WHERE id < 3) SELECT id FROM src)
ORDER BY id;

CREATE VIEW v_enclosing AS
WITH src AS (SELECT 100 AS id)
SELECT id FROM (WITH RECURSIVE src AS (SELECT 1 AS id UNION ALL SELECT id + 1 FROM src WHERE id < 3) SELECT id FROM src);

SELECT id FROM v_enclosing ORDER BY id;

DETACH TABLE v_enclosing;
ATTACH TABLE v_enclosing;
SELECT id FROM v_enclosing ORDER BY id;

SELECT 'the seed reads the CTE of the enclosing query';
WITH src AS (SELECT 100 AS id)
SELECT id FROM (WITH RECURSIVE src AS (SELECT id FROM src UNION ALL SELECT id + 1 FROM src WHERE id < 102) SELECT id FROM src)
ORDER BY id;

CREATE VIEW v_seed AS
WITH src AS (SELECT 100 AS id)
SELECT id FROM (WITH RECURSIVE src AS (SELECT id FROM src UNION ALL SELECT id + 1 FROM src WHERE id < 102) SELECT id FROM src);

SELECT id FROM v_seed ORDER BY id;

SELECT 'an enclosing query declares a recursive CTE of the same name';
WITH RECURSIVE src AS (SELECT 10 AS id UNION ALL SELECT id + 1 FROM src WHERE id < 12)
SELECT id FROM (WITH RECURSIVE src AS (SELECT 1 AS id UNION ALL SELECT id + 1 FROM src WHERE id < 3) SELECT id FROM src)
ORDER BY id;

CREATE VIEW v_recursive AS
WITH RECURSIVE src AS (SELECT 10 AS id UNION ALL SELECT id + 1 FROM src WHERE id < 12)
SELECT id FROM (WITH RECURSIVE src AS (SELECT 1 AS id UNION ALL SELECT id + 1 FROM src WHERE id < 3) SELECT id FROM src);

SELECT id FROM v_recursive ORDER BY id;

SELECT 'the member declares the name of the recursive CTE';
WITH RECURSIVE src AS (SELECT 1 AS id UNION ALL WITH src AS (SELECT 100 AS id) SELECT id + 1 FROM src WHERE id < 3)
SELECT id FROM src ORDER BY id;

CREATE VIEW v_own_name AS
WITH RECURSIVE src AS (SELECT 1 AS id UNION ALL WITH src AS (SELECT 100 AS id) SELECT id + 1 FROM src WHERE id < 3)
SELECT id FROM src;

SELECT id FROM v_own_name ORDER BY id;

SELECT 'an enclosing query declares the name with the suffix of the accumulated state';
WITH src_settled AS (SELECT 2 AS id)
SELECT id FROM (WITH RECURSIVE src AS (SELECT 1 AS id UNION ALL SELECT id + 1 FROM src WHERE id + 1 IN (SELECT id FROM src_settled)) SELECT id FROM src)
ORDER BY id;

CREATE VIEW v_settled AS
WITH src_settled AS (SELECT 2 AS id)
SELECT id FROM (WITH RECURSIVE src AS (SELECT 1 AS id UNION ALL SELECT id + 1 FROM src WHERE id + 1 IN (SELECT id FROM src_settled)) SELECT id FROM src);

SELECT id FROM v_settled ORDER BY id;

DROP VIEW v_enclosing;
DROP VIEW v_seed;
DROP VIEW v_recursive;
DROP VIEW v_own_name;
DROP VIEW v_settled;
