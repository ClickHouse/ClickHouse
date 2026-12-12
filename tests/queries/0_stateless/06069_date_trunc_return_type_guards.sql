-- Test: the argument guards and the result-type choice of dateTrunc.
-- Covers src/Functions/date_trunc.cpp:133-244 (FunctionDateTrunc::getReturnTypeImpl):
-- the rejecting side of the guards on the unit name (lines 150, 155, 159), on the
-- value type (line 174) and on the timezone argument (lines 197, 202). The suite
-- exercises the accepting side of all of them but never the rejecting one, and it
-- never passes a timezone together with a Date value.
-- Expected behaviour: the unit/datetime -> return-type table of the
-- FunctionDocumentation block in src/Functions/date_trunc.cpp (REGISTER_FUNCTION(DateTrunc))
-- and the description of function_date_trunc_return_type_behavior in src/Core/Settings.cpp.

-- A DateTime/DateTime64 result type prints its timezone and the randomizer randomizes this.
SET session_timezone = 'UTC';
-- 0, the default: a Date32/DateTime64 value keeps a Date32/DateTime64 result type.
SET function_date_trunc_return_type_behavior = 0;

-- { echoOn }
-- Documented result types: year/quarter/month/week -> Date, Date32 for a Date32 value;
-- day/hour/minute/second -> DateTime, DateTime64 for a DateTime64 value.
SELECT toTypeName(dateTrunc('month', toDate('2024-05-17')));
SELECT toTypeName(dateTrunc('month', toDate32('2024-05-17')));
SELECT toTypeName(dateTrunc('day', toDateTime64('2024-05-17 01:02:03', 3, 'UTC')));

-- The timezone argument names the timezone of the returned value, so it is accepted
-- on a Date value whose unit yields DateTime, and that timezone reaches the result type.
SELECT toTypeName(dateTrunc('day', toDate('2024-05-17'), 'Asia/Istanbul'));
SELECT dateTrunc('day', toDate('2024-05-17'), 'Asia/Istanbul');

-- It is rejected when the unit yields Date, a type that has no timezone.
SELECT dateTrunc('month', toDate('2024-05-17'), 'UTC'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- It has to be a string.
SELECT dateTrunc('day', toDateTime('2024-05-17 01:02:03', 'UTC'), 42); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The unit has to be a constant string, it may not be empty and it has to name a datepart.
SELECT dateTrunc(materialize('year'), toDate('2024-05-17')); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT dateTrunc('', toDate('2024-05-17')); -- { serverError BAD_ARGUMENTS }
SELECT dateTrunc('fortnight', toDate('2024-05-17')); -- { serverError BAD_ARGUMENTS }

-- The value has to be a Date, a Date32, a DateTime or a DateTime64.
SELECT dateTrunc('year', 'notadate'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT dateTrunc('year', toDecimal32(42.5, 2)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
