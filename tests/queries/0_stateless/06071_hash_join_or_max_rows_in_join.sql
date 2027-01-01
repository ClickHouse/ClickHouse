-- An `OR` join puts the key of each right row in the table of each disjunct, and `max_rows_in_join` counts the keys of all
-- the tables: 60 right rows make 120 keys.

SET join_algorithm = 'hash';
SET query_plan_join_swap_table = 'false';

SELECT count()
FROM (SELECT number AS a, number AS b FROM numbers(10)) AS l
INNER JOIN (SELECT number AS a, number + 1000 AS b FROM numbers(60)) AS r ON l.a = r.a OR l.b = r.b
SETTINGS max_rows_in_join = 100, join_overflow_mode = 'throw'; -- { serverError SET_SIZE_LIMIT_EXCEEDED }

SELECT count()
FROM (SELECT number AS a, number AS b FROM numbers(10)) AS l
INNER JOIN (SELECT number AS a, number + 1000 AS b FROM numbers(60)) AS r ON l.a = r.a OR l.b = r.b
SETTINGS max_rows_in_join = 120, join_overflow_mode = 'throw';
