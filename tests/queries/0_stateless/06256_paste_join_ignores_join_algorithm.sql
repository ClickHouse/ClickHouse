-- `PASTE JOIN` has one implementation, so the `join_algorithm` setting does not apply to it.

SELECT a, b
FROM (SELECT number AS a FROM numbers(3) ORDER BY a) AS t1
PASTE JOIN (SELECT number + 10 AS b FROM numbers(3) ORDER BY b) AS t2
ORDER BY a
SETTINGS join_algorithm = 'full_sorting_merge';

SELECT a, b
FROM (SELECT number AS a FROM numbers(3) ORDER BY a) AS t1
PASTE JOIN (SELECT number + 10 AS b FROM numbers(3) ORDER BY b) AS t2
ORDER BY a
SETTINGS join_algorithm = 'grace_hash';
