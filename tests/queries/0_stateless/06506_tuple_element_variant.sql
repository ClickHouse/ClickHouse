-- An index of `tupleElement` (the `.N` operator) on a `Variant` is applied to the alternative of each row.
-- A name selects an alternative by its type, see 05473_variant_expression_subcolumns.

SELECT 'issue example';
SELECT arrayJoin([(1, 2), (3, '4')]).1;

SELECT 'several alternatives and NULL';
SELECT number, v.1 AS e1, toTypeName(e1), v.2 AS e2, toTypeName(e2), tupleElement(v, -1) AS e3, toTypeName(e3)
FROM
(
    SELECT number, multiIf(
        number % 3 = 0, CAST(CAST((number, toString(number)), 'Tuple(UInt64, String)'), 'Variant(Tuple(UInt64, String), Tuple(UInt64, UInt64))'),
        number % 3 = 1, CAST(CAST((number, number * 10), 'Tuple(UInt64, UInt64)'), 'Variant(Tuple(UInt64, String), Tuple(UInt64, UInt64))'),
        CAST(NULL, 'Variant(Tuple(UInt64, String), Tuple(UInt64, UInt64))')) AS v
    FROM numbers(6)
)
ORDER BY number;

SELECT 'one alternative and NULL';
SELECT number, v.2 AS e2, toTypeName(e2)
FROM
(
    SELECT number, if(number % 2 = 0,
        CAST(CAST((number, toString(number)), 'Tuple(UInt64, String)'), 'Variant(Tuple(UInt64, String), Tuple(UInt64, UInt64))'),
        CAST(NULL, 'Variant(Tuple(UInt64, String), Tuple(UInt64, UInt64))')) AS v
    FROM numbers(4)
)
ORDER BY number;

SELECT 'missing element';
SELECT number, v.2
FROM
(
    SELECT number, multiIf(
        number = 0, CAST(CAST((1, 'x'), 'Tuple(a UInt64, b String)'), 'Variant(Tuple(a UInt64, b String), Tuple(a UInt64))'),
        number = 1, CAST(CAST(tuple(2), 'Tuple(a UInt64)'), 'Variant(Tuple(a UInt64, b String), Tuple(a UInt64))'),
        CAST(NULL, 'Variant(Tuple(a UInt64, b String), Tuple(a UInt64))')) AS v
    FROM numbers(3)
)
ORDER BY number; -- { serverError ARGUMENT_OUT_OF_BOUND }
SELECT number, tupleElement(v, 2, '') AS x, toTypeName(x)
FROM
(
    SELECT number, multiIf(
        number = 0, CAST(CAST((1, 'x'), 'Tuple(a UInt64, b String)'), 'Variant(Tuple(a UInt64, b String), Tuple(a UInt64))'),
        number = 1, CAST(CAST(tuple(2), 'Tuple(a UInt64)'), 'Variant(Tuple(a UInt64, b String), Tuple(a UInt64))'),
        CAST(NULL, 'Variant(Tuple(a UInt64, b String), Tuple(a UInt64))')) AS v
    FROM numbers(3)
)
ORDER BY number;

SELECT 'array alternative';
SELECT number, v.1 AS e1, toTypeName(e1)
FROM
(
    SELECT number, if(number = 0,
        CAST(CAST([(1, 'a'), (2, 'b')], 'Array(Tuple(UInt8, String))'), 'Variant(Array(Tuple(UInt8, String)), Tuple(UInt8, UInt8))'),
        CAST(CAST((3, 4), 'Tuple(UInt8, UInt8)'), 'Variant(Array(Tuple(UInt8, String)), Tuple(UInt8, UInt8))')) AS v
    FROM numbers(2)
)
ORDER BY number;

SELECT 'constant';
SELECT (CAST(CAST((1, 'a'), 'Tuple(UInt8, String)'), 'Variant(Tuple(UInt8, String), String)')).1 AS x, toTypeName(x);

SELECT 'element type that cannot be NULL';
SELECT (CAST(NULL, 'Variant(Tuple(Array(UInt8), String), Tuple(Array(UInt8), UInt8))')).1 AS x, toTypeName(x);

SELECT 'index that is not constant, no index';
SELECT tupleElement(v, number + 1)
FROM (SELECT number, CAST(CAST((1, 'a'), 'Tuple(UInt8, String)'), 'Variant(Tuple(UInt8, String), String)') AS v FROM numbers(2))
SETTINGS variant_throw_on_type_mismatch = 0; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT tupleElement(CAST(CAST((1, 'a'), 'Tuple(UInt8, String)'), 'Variant(Tuple(UInt8, String), String)')); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

SELECT 'default value is not unwrapped';
SELECT tupleElement((1, 2), 1, CAST(NULL, 'Variant(UInt8, String)')) AS x, toTypeName(x);
SELECT tupleElement((1, 2), 1, CAST(NULL, 'Dynamic')) AS x, toTypeName(x);
SELECT tupleElement((1, 2), 5, CAST(NULL, 'Dynamic')) AS x, toTypeName(x);

SELECT 'Dynamic';
SELECT tupleElement(CAST((1, 'a'), 'Dynamic'), 1) AS x, toTypeName(x);
SELECT tupleElement(CAST(CAST((1, 'a'), 'Tuple(a UInt8, b String)'), 'Dynamic'), 'a') AS x, toTypeName(x);

SELECT 'index and name';
DROP TABLE IF EXISTS t_tuple_element_variant;
CREATE TABLE t_tuple_element_variant (id UInt64, v Variant(Tuple(String UInt64), String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_tuple_element_variant SELECT 1, CAST(CAST(tuple(7), 'Tuple(String UInt64)'), 'Variant(Tuple(String UInt64), String)');
INSERT INTO t_tuple_element_variant SELECT 2, CAST('str', 'Variant(Tuple(String UInt64), String)');
INSERT INTO t_tuple_element_variant SELECT 3, CAST(NULL, 'Variant(Tuple(String UInt64), String)');
SELECT id, v.1, tupleElement(v, 'String') FROM t_tuple_element_variant ORDER BY id SETTINGS variant_throw_on_type_mismatch = 0, optimize_functions_to_subcolumns = 0;
SELECT id, v.1, tupleElement(v, 'String') FROM t_tuple_element_variant ORDER BY id SETTINGS variant_throw_on_type_mismatch = 0, optimize_functions_to_subcolumns = 1;
SELECT id, v.1 FROM t_tuple_element_variant ORDER BY id FORMAT Null SETTINGS variant_throw_on_type_mismatch = 1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
DROP TABLE t_tuple_element_variant;
