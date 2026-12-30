-- `toMonday` and the other functions of `FunctionDateOrDateTimeToDateOrDate32` are idempotent only for some argument
-- types. Per the comment at src/Functions/FunctionDateOrDateTimeToDateOrDate32.h:37-38, without extended results a
-- value outside of the `Date` range is clamped to the limit 2149-06-06, which is a Friday and therefore not the start
-- of its own week, so for a `Date32` argument `f(f(x))` differs from `f(x)`. With
-- `enable_extended_results_for_datetime_functions` a `Date32` argument returns `Date32` (see the description of the
-- setting in src/Core/Settings.cpp), so nothing is clamped and the property holds. A `DateTime` argument always
-- returns a `Date` inside the range, so it holds there for both values of the setting.
-- `optimize_idempotent_and_involutive_functions` uses the property in two places: the plan optimization
-- `trySimplifyNestedFunctions` replaces `f(f(x))` with `f(x)`, and `KeyCondition` makes `f(x) = c` false for every `x`
-- when `f(c)` is not `c`. Both are sound, so every result below is the same whether they fire or not; a result only
-- changes if the property is claimed for an argument type that does not have it.

SET session_timezone = 'UTC';
SET query_plan_enable_optimizations = 1;
SET optimize_idempotent_and_involutive_functions = 1;

SELECT '-- the Date limit a Date32 result is clamped to is not the start of its week';
SELECT toDate('2149-06-06'), toDayOfWeek(toDate('2149-06-06')), toMonday(toDate('2149-06-06'));

SELECT '-- Date32 argument, extended results off: not idempotent, f(f(x)) is the Monday of the clamped limit';
SELECT toMonday(materialize(toDate32('2200-03-01'))), toMonday(toMonday(materialize(toDate32('2200-03-01'))))
SETTINGS enable_extended_results_for_datetime_functions = 0;

SELECT '-- Date32 argument, extended results on: idempotent, f(f(x)) is f(x)';
SELECT toMonday(materialize(toDate32('2200-03-01'))), toMonday(toMonday(materialize(toDate32('2200-03-01'))))
SETTINGS enable_extended_results_for_datetime_functions = 1;

SELECT '-- DateTime argument: idempotent for both values of the setting';
SELECT toMonday(materialize(toDateTime('2000-05-17 10:20:30', 'UTC'))), toMonday(toMonday(materialize(toDateTime('2000-05-17 10:20:30', 'UTC'))))
SETTINGS enable_extended_results_for_datetime_functions = 0;
SELECT toMonday(materialize(toDateTime('2000-05-17 10:20:30', 'UTC'))), toMonday(toMonday(materialize(toDateTime('2000-05-17 10:20:30', 'UTC'))))
SETTINGS enable_extended_results_for_datetime_functions = 1;

SELECT '-- the same property in KeyCondition: toMonday(d) = c holds for no row when c is not a Monday';
DROP TABLE IF EXISTS t_date32_monday;
CREATE TABLE t_date32_monday (d Date32) ENGINE = MergeTree ORDER BY d;
-- Monday, Tuesday and Saturday of the week that starts on 2200-02-24; 2200-02-26 is a Wednesday.
INSERT INTO t_date32_monday VALUES ('2200-02-24'), ('2200-02-25'), ('2200-03-01');
SELECT toDayOfWeek(toDate32('2200-02-24')), toDayOfWeek(toDate32('2200-02-26'));
SELECT count() FROM t_date32_monday WHERE toMonday(d) = toDate32('2200-02-24')
SETTINGS enable_extended_results_for_datetime_functions = 1;
SELECT count() FROM t_date32_monday WHERE toMonday(d) = toDate32('2200-02-26')
SETTINGS enable_extended_results_for_datetime_functions = 1;
DROP TABLE t_date32_monday;
