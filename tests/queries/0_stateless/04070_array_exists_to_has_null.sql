-- Verify that arrayExists(x -> x = NULL, ...) is NOT rewritten to has(..., NULL),
-- because the semantics differ: equals(NULL, NULL) is NULL (treated as false by arrayExists),
-- but has([NULL], NULL) returns 1.

SET optimize_rewrite_array_exists_to_has = 1;

-- Untyped NULL
SELECT arrayExists(x -> x = NULL, [NULL]);
SELECT arrayExists(x -> NULL = x, [NULL]);
SELECT arrayExists(x -> x = NULL, [1, 2, NULL]);
SELECT arrayExists(x -> x = NULL, [1, 2, 3]);

-- Typed NULL: CAST(NULL AS Nullable(T)) should also not be rewritten
SELECT arrayExists(x -> x = CAST(NULL AS Nullable(Int8)), [NULL]);
SELECT arrayExists(x -> x = CAST(NULL AS Nullable(Int8)), [1, 2, NULL]);
SELECT arrayExists(x -> x = CAST(NULL AS Nullable(String)), [NULL]);
SELECT arrayExists(x -> x = CAST(NULL AS Nullable(String)), ['a', 'b', NULL]);

-- A NULL element of a tuple: tuple(NULL) = tuple(NULL) is NULL as well
SELECT arrayExists(x -> x = tuple(NULL), [(NULL,)]);
SELECT arrayExists(x -> tuple(NULL) = x, [(NULL,)]);
SELECT arrayExists(x -> x = (1, NULL), [(1, NULL)]);
SELECT arrayExists(x -> x = ((NULL, 1), 2), [((NULL, 1), 2)]);

DROP TABLE IF EXISTS t_04070;
CREATE TABLE t_04070 (arr Array(Tuple(Nullable(Int8)))) ENGINE = Memory;
INSERT INTO t_04070 VALUES ([tuple(CAST(NULL AS Nullable(Int8)))]);
SELECT arrayExists(x -> x = tuple(CAST(NULL AS Nullable(Int8))), arr) FROM t_04070;
SELECT arrayExists(x -> x = tuple(CAST(NULL AS Nullable(Int8))), arr) FROM t_04070 SETTINGS optimize_rewrite_array_exists_to_has = 0;
DROP TABLE t_04070;

-- Arrays and maps compare NULL elements as equal, so these still match
SELECT arrayExists(x -> x = [NULL], [[NULL]]);
SELECT arrayExists(x -> x = ([NULL],), [([NULL],)]);
SELECT arrayExists(x -> x = map(1, NULL), [map(1, NULL)]);
