-- A staleness border derived from an infinite row must not make a later key fill without end once the earlier keys advance.

SELECT '--- inf';
SELECT * FROM values('a Int64, b Int64, c Float64', (0, 2, inf), (1, 3, 1))
ORDER BY a WITH FILL, b DESC WITH FILL FROM 4 TO -1, c WITH FILL STALENESS 2;

SELECT '--- -inf, DESC';
SELECT * FROM values('a Int64, b Int64, c Float64', (0, 2, -inf), (1, 3, 1))
ORDER BY a WITH FILL, b DESC WITH FILL FROM 4 TO -1, c DESC WITH FILL STALENESS -2;

SELECT '--- finite row whose border overflows to inf still fills';
SELECT * FROM values('a Int64, c Float64', (0, 1.7e308))
ORDER BY a WITH FILL TO 2, c WITH FILL STEP 1e306 STALENESS 1.5e308;
