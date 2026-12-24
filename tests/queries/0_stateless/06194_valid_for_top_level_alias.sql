-- A top-level alias in VALID FOR is formatted after the parentheses of the interval, where it cannot be parsed back, so it is rejected.

SELECT formatQuery('CREATE USER u VALID FOR (INTERVAL 1 DAY AS a)'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('ALTER USER u VALID FOR (INTERVAL 1 DAY AS a)'); -- { serverError SYNTAX_ERROR }
SELECT formatQuery('CREATE USER u IDENTIFIED WITH sha256_password BY \'test\' VALID FOR (INTERVAL 1 DAY AS a)'); -- { serverError SYNTAX_ERROR }

-- A nested alias stays inside the parentheses.
SELECT formatQuery('CREATE USER u VALID FOR (INTERVAL (1 AS a) DAY)');
SELECT formatQuery('CREATE USER u VALID FOR INTERVAL 1 DAY');
