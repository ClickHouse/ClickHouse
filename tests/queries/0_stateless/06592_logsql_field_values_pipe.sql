-- Expected behaviour source: parsePipeFieldValues() in src/Parsers/LogsQL/LogsQLPipes.cpp, which
-- implements the LogsQL `field_values` pipe of VictoriaLogs (docs/guides/clickhouse/logsql.mdx
-- links the dialect reference): the result becomes one row per distinct value of one field,
-- together with the number of matching rows as `hits`. The field name may be parenthesized and
-- the number of returned values may be cut with `limit N`; the `filter` clause and the field name
-- prefixes of the VictoriaLogs pipe are not implemented yet. Each value below has a different
-- number of hits, so the rows are in the same order under either ordering rule.

SET session_timezone = 'UTC';

DROP TABLE IF EXISTS logs_06592;
CREATE TABLE logs_06592
(
    `_time` DateTime,
    `_msg` String,
    `x` String
) ENGINE = MergeTree ORDER BY _time;

INSERT INTO logs_06592 VALUES
    ('2024-01-01 00:00:00', 'alpha', 'a'),
    ('2024-01-01 00:01:00', 'beta', 'a'),
    ('2024-01-01 00:02:00', 'gamma', 'a'),
    ('2024-01-01 00:03:00', 'alpha', 'b'),
    ('2024-01-01 00:04:00', 'beta', 'b'),
    ('2024-01-01 00:05:00', 'gamma', 'c');

SET enable_logsql_dialect = 1;
SET logsql_table = 'logs_06592';
SET dialect = 'logsql';

-- One row per distinct value of the field, with the number of rows that carry it: the three
-- values of `x` occur three, two and one times.
* | field_values x;

-- The field name may be wrapped in parentheses, with or without spaces inside them.
* | field_values (x);
* | field_values ( x );

-- An empty field name means `_msg`, like everywhere else in LogsQL: each of the three messages
-- occurs twice.
* | field_values "";

-- A parenthesized field name needs its closing parenthesis.
* | field_values (x nope); -- { error SYNTAX_ERROR }

-- A field name prefix (a `*` with no space before it) names a set of fields; this pipe takes a
-- single field only.
* | field_values x*; -- { error NOT_IMPLEMENTED }

-- The `filter` clause of the VictoriaLogs pipe is not implemented.
* | field_values x filter _msg:alpha; -- { error NOT_IMPLEMENTED }

-- `limit N` keeps the first N values; N is a non-negative integer.
* | field_values x limit 2;
* | field_values (x) limit 1;
* | field_values x limit nope; -- { error SYNTAX_ERROR }

-- The pipe starts a new layer when the pipes before it already sort, project or aggregate. A
-- preceding `sort by` therefore leaves the values and their hits unchanged, and after a first
-- `field_values` the second one counts the rows of that result: one hit per distinct value.
* | sort by (x) | field_values x;
* | field_values x | field_values x;

SET dialect = 'clickhouse';
DROP TABLE logs_06592;
