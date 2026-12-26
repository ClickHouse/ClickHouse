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

SELECT 'the source expressions of constants are not counted for the whole query';
SET max_expanded_ast_elements = 1000;
SELECT 1 AS a0, a0 + 1 AS a1, a1 + 1 AS a2, a2 + 1 AS a3, a3 + 1 AS a4, a4 + 1 AS a5, a5 + 1 AS a6, a6 + 1 AS a7, a7 + 1 AS a8, a8 + 1 AS a9, a9 + 1 AS a10, a10 + 1 AS a11, a11 + 1 AS a12, a12 + 1 AS a13, a13 + 1 AS a14, a14 + 1 AS a15, a15 + 1 AS a16, a16 + 1 AS a17, a17 + 1 AS a18, a18 + 1 AS a19, a19 + 1 AS a20, a20 + 1 AS a21, a21 + 1 AS a22, a22 + 1 AS a23, a23 + 1 AS a24, a24 + 1 AS a25, a25 + 1 AS a26, a26 + 1 AS a27, a27 + 1 AS a28, a28 + 1 AS a29, a29 + 1 AS a30;

SELECT 'the default expressions of a table are not counted together';
SET max_expanded_ast_elements = 1000;
DROP TABLE IF EXISTS t_default_chain;
CREATE TABLE t_default_chain (c0 UInt64, c1 UInt64 DEFAULT c0 + 1, c2 UInt64 DEFAULT c1 + 1, c3 UInt64 DEFAULT c2 + 1, c4 UInt64 DEFAULT c3 + 1, c5 UInt64 DEFAULT c4 + 1, c6 UInt64 DEFAULT c5 + 1, c7 UInt64 DEFAULT c6 + 1, c8 UInt64 DEFAULT c7 + 1, c9 UInt64 DEFAULT c8 + 1, c10 UInt64 DEFAULT c9 + 1, c11 UInt64 DEFAULT c10 + 1, c12 UInt64 DEFAULT c11 + 1, c13 UInt64 DEFAULT c12 + 1, c14 UInt64 DEFAULT c13 + 1, c15 UInt64 DEFAULT c14 + 1, c16 UInt64 DEFAULT c15 + 1, c17 UInt64 DEFAULT c16 + 1, c18 UInt64 DEFAULT c17 + 1, c19 UInt64 DEFAULT c18 + 1, c20 UInt64 DEFAULT c19 + 1, c21 UInt64 DEFAULT c20 + 1, c22 UInt64 DEFAULT c21 + 1, c23 UInt64 DEFAULT c22 + 1, c24 UInt64 DEFAULT c23 + 1, c25 UInt64 DEFAULT c24 + 1, c26 UInt64 DEFAULT c25 + 1, c27 UInt64 DEFAULT c26 + 1, c28 UInt64 DEFAULT c27 + 1, c29 UInt64 DEFAULT c28 + 1, c30 UInt64 DEFAULT c29 + 1) ENGINE = Memory;
INSERT INTO t_default_chain (c0) VALUES (10);
SELECT c30 FROM t_default_chain;
DROP TABLE t_default_chain;
