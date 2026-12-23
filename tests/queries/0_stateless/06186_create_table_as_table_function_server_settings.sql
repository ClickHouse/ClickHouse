-- Tags: no-replicated-database

-- The arguments of a table defined AS `values`, `numbers`, `zeros`, `primes` or `generate_series` are evaluated with the
-- server settings, so the table keeps its rows when it is attached under other session settings.
-- A new `CREATE TABLE` with these functions is not supported, after its arguments are checked: the tables are defined
-- by a full `ATTACH`, which needs no `UUID` in an `Ordinary` database.

DROP TABLE IF EXISTS t_numbers_basic;
DROP TABLE IF EXISTS t_bool;
DROP TABLE IF EXISTS t_wallaby;
SET allow_deprecated_database_ordinary = 1;
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary;
USE {CLICKHOUSE_DATABASE_1:Identifier};

-- Control: the two settings give different values here, so the comparisons below are not trivially equal.
SET date_time_input_format = 'best_effort_us', cast_string_to_date_time_mode = 'best_effort_us';
SELECT 'control us', toDayOfMonth(toDateTime('1/2/2024 00:00:00', 'UTC'));
-- A full `ATTACH` logs that it is not recommended.
SET send_logs_level = 'fatal';
ATTACH TABLE t_values (d DateTime('UTC')) AS values('d DateTime(\'UTC\')', '1/2/2024 10:00:00');
ATTACH TABLE t_values_inferred (c1 DateTime('UTC')) AS values(toDateTime('1/2/2024 10:00:00', 'UTC'));
ATTACH TABLE t_numbers (number UInt64) AS numbers(toDayOfMonth(toDateTime('1/2/2024 00:00:00', 'UTC')));
ATTACH TABLE t_zeros (zero UInt8) AS zeros(toDayOfMonth(toDateTime('1/2/2024 00:00:00', 'UTC')));
ATTACH TABLE t_primes (prime UInt64) AS primes(toDayOfMonth(toDateTime('1/2/2024 00:00:00', 'UTC')));
ATTACH TABLE t_series (generate_series UInt64) AS generate_series(1, toDayOfMonth(toDateTime('1/2/2024 00:00:00', 'UTC')));
CREATE TABLE t_saved ENGINE = Memory AS SELECT
    (SELECT any(d) FROM t_values) AS v, (SELECT any(c1) FROM t_values_inferred) AS vi,
    (SELECT count() FROM t_numbers) AS n, (SELECT count() FROM t_zeros) AS z,
    (SELECT count() FROM t_primes) AS p, (SELECT count() FROM t_series) AS s;

SET date_time_input_format = 'best_effort', cast_string_to_date_time_mode = 'best_effort';
SELECT 'control', toDayOfMonth(toDateTime('1/2/2024 00:00:00', 'UTC'));
DETACH TABLE t_values PERMANENTLY;
ATTACH TABLE t_values;
DETACH TABLE t_values_inferred PERMANENTLY;
ATTACH TABLE t_values_inferred;
DETACH TABLE t_numbers PERMANENTLY;
ATTACH TABLE t_numbers;
DETACH TABLE t_zeros PERMANENTLY;
ATTACH TABLE t_zeros;
DETACH TABLE t_primes PERMANENTLY;
ATTACH TABLE t_primes;
DETACH TABLE t_series PERMANENTLY;
ATTACH TABLE t_series;
SELECT 'attached under best_effort', (SELECT any(d) FROM t_values) = v, (SELECT any(c1) FROM t_values_inferred) = vi,
    (SELECT count() FROM t_numbers) = n, (SELECT count() FROM t_zeros) = z, (SELECT count() FROM t_primes) = p,
    (SELECT count() FROM t_series) = s FROM t_saved;

-- Under these settings the arguments cannot be evaluated at all: ATTACH still works, because a stored definition is evaluated with
-- the server settings. A fresh CREATE is also checked as the query, so it is refused.
-- t_values_inferred is not attached here: the types of its columns are inferred with the session settings, as before.
SET date_time_input_format = 'basic', cast_string_to_date_time_mode = 'basic';
SELECT 'control basic', toDateTimeOrNull('1/2/2024 00:00:00', 'UTC');
DETACH TABLE t_values PERMANENTLY;
ATTACH TABLE t_values;
DETACH TABLE t_numbers PERMANENTLY;
ATTACH TABLE t_numbers;
DETACH TABLE t_zeros PERMANENTLY;
ATTACH TABLE t_zeros;
DETACH TABLE t_primes PERMANENTLY;
ATTACH TABLE t_primes;
DETACH TABLE t_series PERMANENTLY;
ATTACH TABLE t_series;
SELECT 'attached under basic', (SELECT any(d) FROM t_values) = v,
    (SELECT count() FROM t_numbers) = n, (SELECT count() FROM t_zeros) = z, (SELECT count() FROM t_primes) = p,
    (SELECT count() FROM t_series) = s FROM t_saved;
USE {CLICKHOUSE_DATABASE:Identifier};
CREATE TABLE t_numbers_basic AS numbers(toDayOfMonth(toDateTime('1/2/2024 00:00:00', 'UTC'))); -- { serverError CANNOT_PARSE_DATETIME }

-- A definition the server settings reject is refused at a full ATTACH, instead of creating a table that cannot be attached again.
SET bool_true_representation = 'da';
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_bool (b Bool) AS values('b Bool', 'da'); -- { serverError CANNOT_PARSE_BOOL }

-- A fresh definition is checked as the query: an aggregate whose codec the query does not enable is refused.
SET enable_wallaby_codec = 0;
CREATE TABLE t_wallaby AS values('x Float64', arrayReduce('estimateCompressionRatio(\'Wallaby\')', [1.])); -- { serverError BAD_ARGUMENTS }

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE IF EXISTS t_numbers_basic;
DROP TABLE IF EXISTS t_bool;
DROP TABLE IF EXISTS t_wallaby;
