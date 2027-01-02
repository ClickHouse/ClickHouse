-- `concat`, `concatWithSeparator` and `format` write the arguments that are not strings with their default serializations:
-- the text of a point in time depends on its time zone, so these functions are not stable for such arguments.

SET allow_time_zone_dependent_functions_in_keys = 0;

DROP TABLE IF EXISTS t_text;

CREATE TABLE t_text (ts DateTime) ENGINE = MergeTree ORDER BY concat(ts, ''); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_text (ts DateTime) ENGINE = MergeTree ORDER BY concatAssumeInjective(ts, ''); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_text (ts DateTime) ENGINE = MergeTree ORDER BY concatWithSeparator('-', ts, 'x'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_text (ts DateTime) ENGINE = MergeTree ORDER BY concatWithSeparatorIgnoreNulls('-', ts, 'x'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_text (ts DateTime) ENGINE = MergeTree ORDER BY format('{}{}', ts, 'x'); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_text (ts DateTime, INDEX idx concat(ts, 'x') TYPE bloom_filter) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_text (a Array(DateTime)) ENGINE = MergeTree ORDER BY concat('x', a); -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_text (ts Nullable(DateTime64(3))) ENGINE = MergeTree ORDER BY concat(ts, 'x') SETTINGS allow_nullable_key = 1; -- { serverError BAD_ARGUMENTS }

-- A point in time in UTC, strings and numbers are written in the same way everywhere.
CREATE TABLE t_text (ts DateTime('UTC'), s String, n UInt64) ENGINE = MergeTree
    ORDER BY (concat(ts, s, n), concatWithSeparator('-', ts, s, n), concatWithSeparatorIgnoreNulls('-', ts, s, n), format('{}{}{}', ts, s, n));
DROP TABLE t_text;

-- Arrays are concatenated as arrays, and a single argument is converted by `toString`.
CREATE TABLE t_text (a Array(DateTime), b Array(DateTime)) ENGINE = MergeTree ORDER BY concat(a, b);
DROP TABLE t_text;
-- A value that follows an array or a tuple is added to it as an element, without being written as text.
CREATE TABLE t_text (a Array(DateTime), ts DateTime) ENGINE = MergeTree ORDER BY concat(a, ts);
DROP TABLE t_text;
CREATE TABLE t_text (t Tuple(DateTime), ts DateTime) ENGINE = MergeTree ORDER BY concat(t, ts, 'x');
DROP TABLE t_text;
CREATE TABLE t_text (ts DateTime) ENGINE = MergeTree ORDER BY concat(ts); -- { serverError BAD_ARGUMENTS }

SET allow_time_zone_dependent_functions_in_keys = 1;
CREATE TABLE t_text (ts DateTime) ENGINE = MergeTree ORDER BY concat(ts, '');
DROP TABLE t_text;
