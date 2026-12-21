-- topKWeighted and approx_top_sum count a weight as UInt64: a weight of a wider integer type must be from 0 to the maximum of UInt64.

SELECT topKWeighted(2, 10, 'counts')(k, w) FROM VALUES('k String, w UInt128', ('a', toUInt128('18446744073709551616')), ('b', toUInt128(1))); -- { serverError BAD_ARGUMENTS }
SELECT approx_top_sum(2, 10)(k, w) FROM VALUES('k String, w UInt256', ('a', toUInt256('18446744073709551616')), ('b', 1)); -- { serverError BAD_ARGUMENTS }
SELECT topKWeighted(2)(k, w) FROM VALUES('k String, w Int128', ('a', toInt128('18446744073709551617')), ('b', 3)); -- { serverError BAD_ARGUMENTS }
SELECT topKWeighted(2)(k, w) FROM VALUES('k String, w Int256', ('a', -1), ('b', 3)); -- { serverError BAD_ARGUMENTS }
SELECT topKWeighted(2)(k, w) FROM VALUES('k String, w UInt512', ('a', toUInt512('18446744073709551618')), ('b', 3)); -- { serverError BAD_ARGUMENTS }
SELECT topKWeighted(2)(k, w) FROM VALUES('k String, w Int512', ('a', toInt512('-18446744073709551616')), ('b', 3)); -- { serverError BAD_ARGUMENTS }

-- Each way a row is added: a numeric key, GROUP BY, a Nullable weight, an Array key, a String key.
SELECT topKWeighted(2)(number, if(number = 1, toUInt128('18446744073709551616'), toUInt128(number + 1))) FROM numbers(3); -- { serverError BAD_ARGUMENTS }
SELECT number % 2 AS g, topKWeighted(2)(number, if(number = 1, toUInt128('18446744073709551616'), toUInt128(number + 1))) FROM numbers(4) GROUP BY g; -- { serverError BAD_ARGUMENTS }
SELECT topKWeighted(2)(number, toNullable(if(number = 1, toUInt128('18446744073709551616'), toUInt128(number + 1)))) FROM numbers(3); -- { serverError BAD_ARGUMENTS }
SELECT topKWeighted(2)([number], if(number = 1, toUInt128('18446744073709551616'), toUInt128(number + 1))) FROM numbers(3); -- { serverError BAD_ARGUMENTS }
SELECT topKWeighted(2)(toString(number), if(number = 1, toUInt128('18446744073709551616'), toUInt128(number + 1))) FROM numbers(3); -- { serverError BAD_ARGUMENTS }

-- A row that -If skips is not checked.
SELECT topKWeightedIf(2, 10, 'counts')(number, if(number = 1, toUInt128('18446744073709551616'), toUInt128(number + 1)), number != 1) FROM numbers(3);

-- Weights that fit are counted as UInt64 weights are.
SELECT topKWeighted(2, 10, 'counts')(k, w) FROM VALUES('k String, w UInt128', ('a', 3), ('b', 1), ('a', 2));
SELECT topKWeighted(2, 10, 'counts')(k, w) FROM VALUES('k String, w UInt128', ('a', toUInt128('18446744073709551615')), ('b', 1));
SELECT approx_top_sum(2)(k, w) FROM VALUES('k String, w Int256', ('a', 18446744073709551615), ('b', 2));
