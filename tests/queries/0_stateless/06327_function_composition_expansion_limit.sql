-- The function composition operator `|` copies the body of the left function for every use of the argument of the right one,
-- so the work of a chain is counted against max_expanded_ast_elements, including the copies that a later step drops.

SET max_expanded_ast_elements = 1000;
DROP TABLE IF EXISTS t_composition_default;

SELECT 'within and over the limit';
SELECT arrayMap((_1 + _1) | (_1 + _1) | (_1 + _1), [1, 2]);
WITH x -> x + 1 AS f SELECT arrayMap(f | f | f, [1]);
SELECT arrayMap((_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1), [1]); -- { serverError BAD_ARGUMENTS }

SELECT 'copies that a later step drops';
SELECT arrayMap((_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (x -> 1), [1]); -- { serverError BAD_ARGUMENTS }
WITH x -> x + x AS f SELECT arrayMap(f | f | f | f | f | f | f | f | f | f | f | f | (x -> 1), [1]); -- { serverError BAD_ARGUMENTS }

SELECT 'steps that use the argument once';
SELECT arrayMap((_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1), [1]);
SELECT arrayMap((_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + 0) | (_1 + 0) | (_1 + 0) | (_1 + 0) | (_1 + 0), [1]); -- { serverError BAD_ARGUMENTS }

SELECT 'a lambda operand used many times';
WITH x -> x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 AS f SELECT arrayMap(f | (x -> 1), [1]);
WITH x -> x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 + x * 2 AS f SELECT arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]), arrayMap(f | (x -> 1), [1]); -- { serverError BAD_ARGUMENTS }

SELECT 'a lambda with many arguments';
SELECT arrayMap((a1 -> a1 + a1) | (_1 + _1) | (_1 + _1) | (_1 + _1), [1]);
SELECT arrayMap(((a1, a2, a3, a4, a5, a6, a7, a8, a9, a10, a11, a12, a13, a14, a15, a16, a17, a18, a19, a20) -> a1 + a1) | (_1 + _1) | (_1 + _1) | (_1 + _1), [1], [1], [1], [1], [1], [1], [1], [1], [1], [1], [1], [1], [1], [1], [1], [1], [1], [1], [1], [1]); -- { serverError BAD_ARGUMENTS }

SELECT 'a nested composition walked by the enclosing ones';
SELECT arrayMap((x -> 1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1), [1]);
SELECT arrayMap((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((x -> 1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1))))))))))))))))), [1]); -- { serverError BAD_ARGUMENTS }

SELECT 'member access on an argument';
SELECT arrayMap(((a1, a2) -> a1.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x) | (x -> 1), [1], [1]);
SELECT arrayMap(((a1, a2, a3, a4, a5, a6, a7, a8, a9, a10) -> a1.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x) | (x -> 1), [1], [1], [1], [1], [1], [1], [1], [1], [1], [1]); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap((a1 -> a1.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x) | (x -> 1), [1]);
SELECT arrayMap((a1 -> a1.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x) | (x -> 1), [1]); -- { serverError BAD_ARGUMENTS }

SELECT 'a default expression';
CREATE TABLE t_composition_default (c Array(UInt64) DEFAULT arrayMap((_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (x -> 1), [1])) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
DROP TABLE IF EXISTS t_composition_default;
