-- `studentTTestOneSample([confidence_level])(sample_data, population_mean)` takes exactly two arguments,
-- and the optional confidence level is a "Float in (0, 1)": see the `FunctionDocumentation` block of the
-- function in `src/AggregateFunctions/AggregateFunctionStudentTTestOneSample.cpp` (syntax, the
-- `confidence_level` parameter, and "requires one or two arguments"). Every call in the first three
-- groups below is outside that contract and must be rejected. The last group is inside it and must
-- return the numbers of the two documented examples.

-- A wrong number of arguments. Two error names are allowed because either of the two checks may reject
-- the call: the creator of the function answers NUMBER_OF_ARGUMENTS_DOESNT_MATCH, its constructor
-- answers BAD_ARGUMENTS. The test asserts only that such a call is rejected.
SELECT studentTTestOneSample(x) FROM (SELECT 1. AS x); -- { serverError BAD_ARGUMENTS, NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT finalizeAggregation(CAST(unhex('00'), 'AggregateFunction(studentTTestOneSample, Float64)')); -- { serverError BAD_ARGUMENTS, NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT studentTTestOneSample() FROM (SELECT 1. AS x); -- { serverError BAD_ARGUMENTS, NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT studentTTestOneSample(x, 1., 2.) FROM (SELECT 1. AS x); -- { serverError BAD_ARGUMENTS, NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

-- A confidence level that is not a finite number.
SELECT studentTTestOneSample(nan)(x, 20.) FROM (SELECT 1. AS x); -- { serverError BAD_ARGUMENTS }
SELECT studentTTestOneSample(inf)(x, 20.) FROM (SELECT 1. AS x); -- { serverError BAD_ARGUMENTS }

-- A finite confidence level that is not in the open interval (0, 1), and the two levels that are in it
-- but closer than DBL_EPSILON to a boundary, so that the width of the interval cannot be represented.
SELECT studentTTestOneSample(0.0)(x, 20.) FROM (SELECT 1. AS x); -- { serverError BAD_ARGUMENTS }
SELECT studentTTestOneSample(1.5)(x, 20.) FROM (SELECT 1. AS x); -- { serverError BAD_ARGUMENTS }
SELECT studentTTestOneSample(1e-17)(x, 20.) FROM (SELECT 1. AS x); -- { serverError BAD_ARGUMENTS }
SELECT studentTTestOneSample(0.9999999999999999)(x, 20.) FROM (SELECT 1. AS x); -- { serverError BAD_ARGUMENTS }

-- Two arguments and a confidence level in (0, 1) still reach the result path. Both rows hold the values
-- of the documented examples, rounded: 3.2378108288009266, 0.023005151817711317, and the 95% interval
-- 20.230116092352564 .. 22.00321724098077.
SELECT 'two elements', round(r.1, 6), round(r.2, 6)
FROM (SELECT studentTTestOneSample(x, 20.) AS r FROM values('x Float64', 20.3, 21.1, 21.9, 21.7, 19.9, 21.8));
SELECT 'four elements', round(r.1, 6), round(r.2, 6), round(r.3, 6), round(r.4, 6)
FROM (SELECT studentTTestOneSample(0.95)(x, 20.) AS r FROM values('x Float64', 20.3, 21.1, 21.9, 21.7, 19.9, 21.8));
