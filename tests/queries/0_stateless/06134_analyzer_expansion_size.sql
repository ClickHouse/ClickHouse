-- A short query makes the analyzer resolve a huge tree through lambdas and aliases.

SELECT 'the results of the lambdas are dropped';
SET max_expanded_ast_elements = 10000;
WITH x -> 1 AS h, x -> h(x + x) AS f0, x -> h(f0(x) + f0(x)) AS f1, x -> h(f1(x) + f1(x)) AS f2, x -> h(f2(x) + f2(x)) AS f3, x -> h(f3(x) + f3(x)) AS f4, x -> h(f4(x) + f4(x)) AS f5, x -> h(f5(x) + f5(x)) AS f6, x -> h(f6(x) + f6(x)) AS f7, x -> h(f7(x) + f7(x)) AS f8, x -> h(f8(x) + f8(x)) AS f9, x -> h(f9(x) + f9(x)) AS f10, x -> h(f10(x) + f10(x)) AS f11, x -> h(f11(x) + f11(x)) AS f12
SELECT f12(1); -- { serverError BAD_ARGUMENTS }
WITH x -> 1 AS h, x -> h(x + x) AS f0, x -> h(f0(x) + f0(x)) AS f1, x -> h(f1(x) + f1(x)) AS f2, x -> h(f2(x) + f2(x)) AS f3
SELECT f3(1);

SELECT 'the lambdas return their arguments';
SET max_expanded_ast_elements = 10000;
WITH x -> x AS h, x -> h(h(x)) AS g0, x -> g0(g0(x)) AS g1, x -> g1(g1(x)) AS g2, x -> g2(g2(x)) AS g3, x -> g3(g3(x)) AS g4, x -> g4(g4(x)) AS g5, x -> g5(g5(x)) AS g6, x -> g6(g6(x)) AS g7, x -> g7(g7(x)) AS g8, x -> g8(g8(x)) AS g9, x -> g9(g9(x)) AS g10, x -> g10(g10(x)) AS g11, x -> g11(g11(x)) AS g12
SELECT g12(1); -- { serverError BAD_ARGUMENTS }
WITH x -> x AS h, x -> h(h(x)) AS g0, x -> g0(g0(x)) AS g1, x -> g1(g1(x)) AS g2, x -> g2(g2(x)) AS g3
SELECT g3(1);

SELECT 'the copies of the lambdas are counted for the whole query';
SET max_expanded_ast_elements = DEFAULT;
WITH x -> x + 1 AS f
SELECT f(f(f(f(number)))), (SELECT f(1) SETTINGS max_expanded_ast_elements = 20) FROM numbers(1) SETTINGS max_expanded_ast_elements = 1000;

SELECT 'the copies of the aliases are counted together';
SET max_expanded_ast_elements = 200;
SELECT number AS a0, sin(a0) AS a1, sin(a1) AS a2, sin(a2) AS a3, sin(a3) AS a4, sin(a4) AS a5, sin(a5) AS a6, sin(a6) AS a7, sin(a7) AS a8, sin(a8) AS a9, sin(a9) AS a10, sin(a10) AS a11, sin(a11) AS a12, sin(a12) AS a13, sin(a13) AS a14, sin(a14) AS a15, sin(a15) AS a16, sin(a16) AS a17, sin(a17) AS a18, sin(a18) AS a19, sin(a19) AS a20, sin(a20) AS a21, sin(a21) AS a22, sin(a22) AS a23, sin(a23) AS a24, sin(a24) AS a25, sin(a25) AS a26, sin(a26) AS a27, sin(a27) AS a28, sin(a28) AS a29, sin(a29) AS a30 FROM numbers(1) FORMAT Null; -- { serverError BAD_ARGUMENTS }
SELECT number AS a0, sin(a0) AS a1, sin(a1) AS a2, sin(a2) AS a3, sin(a3) AS a4, sin(a4) AS a5 FROM numbers(1);

SELECT 'the uses of an alias are counted together';
SET max_expanded_ast_elements = 1000;
WITH number + 1 AS a0, a0 + a0 AS a1, a1 + a1 AS a2, a2 + a2 AS a3, a3 + a3 AS a4, a4 + a4 AS a5, a5 + a5 AS a6
SELECT a6 + 0, a6 + 1, a6 + 2, a6 + 3, a6 + 4, a6 + 5, a6 + 6, a6 + 7, a6 + 8, a6 + 9 FROM numbers(1) FORMAT Null; -- { serverError BAD_ARGUMENTS }
WITH number + 1 AS a0, a0 + a0 AS a1, a1 + a1 AS a2, a2 + a2 AS a3, a3 + a3 AS a4, a4 + a4 AS a5, a5 + a5 AS a6
SELECT a6 + 0 FROM numbers(1);
