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
SELECT arrayMap((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((_1 + 0) | ((x -> 1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1)))))), [1]); -- { serverError BAD_ARGUMENTS }

SELECT 'member access on an argument';
SELECT arrayMap(((a1, a2) -> a1.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x) | (x -> 1), [1], [1]);
SELECT arrayMap(((a1, a2, a3, a4, a5, a6, a7, a8, a9, a10) -> a1.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x) | (x -> 1), [1], [1], [1], [1], [1], [1], [1], [1], [1], [1]); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap((a1 -> a1.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x) | (x -> 1), [1]);
SELECT arrayMap((a1 -> a1.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x) | (x -> 1), [1]); -- { serverError BAD_ARGUMENTS }

SELECT 'the names in identifiers and lambda arguments';
SELECT arrayMap((a -> outer.x.x.x.x.x) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> 1), [1]);
SELECT arrayMap((a -> outer.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x.x) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> 1), [1]); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap((a -> ((b1, b2, b3, b4, b5) -> 1)) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> 1), [1]);
SELECT arrayMap((a -> ((b1, b2, b3, b4, b5, b6, b7, b8, b9, b10, b11, b12, b13, b14, b15, b16, b17, b18, b19, b20, b21, b22, b23, b24, b25, b26, b27, b28, b29, b30, b31, b32, b33, b34, b35, b36, b37, b38, b39, b40) -> 1)) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> 1), [1]); -- { serverError BAD_ARGUMENTS }

SELECT 'the names in matchers and the settings of subqueries';
SELECT arrayMap((a -> COLUMNS(c1, c2, c3, c4, c5)) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> 1), [1]);
SELECT arrayMap((a -> COLUMNS(c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15, c16, c17, c18, c19, c20, c21, c22, c23, c24, c25, c26, c27, c28, c29, c30, c31, c32, c33, c34, c35, c36, c37, c38, c39, c40)) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> 1), [1]); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap((a -> tuple(* EXCEPT (c1, c2, c3, c4, c5))) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> 1), [1]);
SELECT arrayMap((a -> tuple(* EXCEPT (c1, c2, c3, c4, c5, c6, c7, c8, c9, c10, c11, c12, c13, c14, c15, c16, c17, c18, c19, c20, c21, c22, c23, c24, c25, c26, c27, c28, c29, c30, c31, c32, c33, c34, c35, c36, c37, c38, c39, c40))) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> 1), [1]); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap((a -> tuple(a, (SELECT 1 SETTINGS max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1))) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> 1), [1]);
SELECT arrayMap((a -> tuple(a, (SELECT 1 SETTINGS max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1, max_threads = 1))) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> 1), [1]); -- { serverError BAD_ARGUMENTS }
SELECT arrayMap((a -> tuple(a, (SELECT 1 SETTINGS additional_table_filters = {'t1': '1', 't2': '1', 't3': '1', 't4': '1', 't5': '1'}))) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> 1), [1]);
SELECT arrayMap((a -> tuple(a, (SELECT 1 SETTINGS additional_table_filters = {'t1': '1', 't2': '1', 't3': '1', 't4': '1', 't5': '1', 't6': '1', 't7': '1', 't8': '1', 't9': '1', 't10': '1', 't11': '1', 't12': '1', 't13': '1', 't14': '1', 't15': '1', 't16': '1', 't17': '1', 't18': '1', 't19': '1', 't20': '1', 't21': '1', 't22': '1', 't23': '1', 't24': '1', 't25': '1', 't26': '1', 't27': '1', 't28': '1', 't29': '1', 't30': '1', 't31': '1', 't32': '1', 't33': '1', 't34': '1', 't35': '1', 't36': '1', 't37': '1', 't38': '1', 't39': '1', 't40': '1'}))) | (x -> tuple(x, x)) | (x -> tuple(x, x)) | (x -> 1), [1]); -- { serverError BAD_ARGUMENTS }

SELECT 'the memory of the copies';
SELECT arrayMap((_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (x -> 1), [1]) SETTINGS max_expanded_ast_elements = 1000000000, max_memory_usage = 100000000; -- { serverError MEMORY_LIMIT_EXCEEDED }

SELECT 'a default expression';
CREATE TABLE t_composition_default (c Array(UInt64) DEFAULT arrayMap((_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (x -> 1), [1])) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
DROP TABLE IF EXISTS t_composition_default;
