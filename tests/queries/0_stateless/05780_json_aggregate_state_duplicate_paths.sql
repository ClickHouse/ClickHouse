-- A serialized value of a `JSON` column in an aggregate state (here of `groupArray`) has every path of a row once,
-- in sorted order. A repeated path must be rejected instead of producing a column with subcolumns of different sizes.

-- The state of `groupArray` with one row: the number of paths, then the size of the path, the path,
-- the size of the value and the value (Dynamic binary: type `Int64` and the number) for every path.
WITH
    '0100000000000000' || hex('a') || '0900000000000000' || '0A0100000000000000' AS path_a,
    '0100000000000000' || hex('b') || '0900000000000000' || '0A0200000000000000' AS path_b,
    '013C' || '0200000000000000' AS header
SELECT
    finalizeAggregation(CAST(unhex(header || path_a || path_b), 'AggregateFunction(groupArray, JSON)')),
    finalizeAggregation(CAST(unhex(header || path_a || path_b), 'AggregateFunction(groupArray, JSON(max_dynamic_paths = 0))'));

-- The same path twice: into a dynamic path and into shared data.
WITH
    '0100000000000000' || hex('a') || '0900000000000000' || '0A0100000000000000' AS path_a,
    '013C' || '0200000000000000' AS header
SELECT finalizeAggregation(CAST(unhex(header || path_a || path_a), 'AggregateFunction(groupArray, JSON)')); -- { serverError INCORRECT_DATA }

WITH
    '0100000000000000' || hex('a') || '0900000000000000' || '0A0100000000000000' AS path_a,
    '013C' || '0200000000000000' AS header
SELECT finalizeAggregation(CAST(unhex(header || path_a || path_a), 'AggregateFunction(groupArray, JSON(max_dynamic_paths = 0))')); -- { serverError INCORRECT_DATA }

-- Paths out of order in shared data.
WITH
    '0100000000000000' || hex('a') || '0900000000000000' || '0A0100000000000000' AS path_a,
    '0100000000000000' || hex('b') || '0900000000000000' || '0A0200000000000000' AS path_b,
    '013C' || '0200000000000000' AS header
SELECT finalizeAggregation(CAST(unhex(header || path_b || path_a), 'AggregateFunction(groupArray, JSON(max_dynamic_paths = 0))')); -- { serverError INCORRECT_DATA }

-- A typed path repeated as a dynamic path or in shared data. Typed paths come first in the serialized value.
SELECT finalizeAggregation(CAST(
    unhex('012a0300000000000000010000000000000001000000000000006109000000000000000a0100000000000000'),
    'AggregateFunction(groupArray, JSON(a Int64))')); -- { serverError INCORRECT_DATA }

SELECT finalizeAggregation(CAST(
    unhex('012a0300000000000000010000000000000001000000000000006109000000000000000a0100000000000000'),
    'AggregateFunction(groupArray, JSON(a Int64, max_dynamic_paths = 0))')); -- { serverError INCORRECT_DATA }

-- The value of every path takes exactly its declared size. States of `groupUniqArray` / `groupArray` of `Tuple(JSON)`
-- with the layout above; the value of 'a' is the Dynamic binary of the String 'x': 15 01 78.
SELECT finalizeAggregation(CAST(unhex('011C01000000000000000100000000000000610300000000000000150178'), 'AggregateFunction(groupUniqArray, Tuple(JSON))'));
-- The size of the value is 0, the value must not be read from the following bytes.
SELECT finalizeAggregation(CAST(unhex('011C01000000000000000100000000000000610000000000000000150178'), 'AggregateFunction(groupUniqArray, Tuple(JSON))')); -- { serverError INCORRECT_DATA }
-- The size of the value is larger than the rest of the state.
SELECT finalizeAggregation(CAST(unhex('011C01000000000000000100000000000000610400000000000000150178'), 'AggregateFunction(groupUniqArray, Tuple(JSON))')); -- { serverError ATTEMPT_TO_READ_AFTER_EOF }
-- The size of the value of 'a' is larger than the value, 'b' follows.
SELECT finalizeAggregation(CAST(unhex('0130020000000000000001000000000000006104000000000000001501780100000000000000620300000000000000150179'), 'AggregateFunction(groupArray, Tuple(JSON))')); -- { serverError INCORRECT_DATA }
-- Two rows, 'a' is a dynamic path already when the second row is read.
SELECT finalizeAggregation(CAST(unhex('021C010000000000000001000000000000006103000000000000001501781C0100000000000000010000000000000061030000000000000015017A'), 'AggregateFunction(groupArray, Tuple(JSON))'));
SELECT finalizeAggregation(CAST(unhex('021C010000000000000001000000000000006103000000000000001501781C0100000000000000010000000000000061000000000000000015017A'), 'AggregateFunction(groupArray, Tuple(JSON))')); -- { serverError INCORRECT_DATA }

-- A valid state still reads back when its paths were in shared data and become dynamic paths, including a JSON inside an array.
SELECT finalizeAggregation(CAST(CAST(groupArrayState(tuple(j)) AS String), 'AggregateFunction(groupArray, Tuple(JSON))'))
FROM (SELECT '{"a":{"b":"u"},"c":"x","d":[{"e":"v"},{"f":"y"}]}'::JSON(max_dynamic_paths = 1) AS j);
