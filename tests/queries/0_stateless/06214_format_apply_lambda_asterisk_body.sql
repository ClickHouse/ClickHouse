-- A lambda of `APPLY` whose body is an asterisk or a `COLUMNS` matcher is formatted in parentheses,
-- otherwise the transformer that follows it is parsed as a transformer of the body.

SELECT formatQuerySingleLine('SELECT * APPLY(x -> t.*) REPLACE(a AS a) FROM t') FORMAT TSVRaw;
SELECT formatQuerySingleLine('SELECT * APPLY(x -> COLUMNS(\'a\')) EXCEPT (a) FROM t') FORMAT TSVRaw;
SELECT formatQuerySingleLine('SELECT * APPLY(x -> COLUMNS(a, b)) APPLY toString FROM t') FORMAT TSVRaw;
SELECT formatQuerySingleLine('SELECT * APPLY(x -> x + 1) REPLACE(a AS a) FROM t') FORMAT TSVRaw;
SELECT formatQuerySingleLine('INSERT INTO t (* APPLY(x -> t.*) REPLACE(a AS a)) VALUES (10)') FORMAT TSVRaw;

DROP TABLE IF EXISTS t_replace_a;
CREATE TABLE t_replace_a (a UInt8) ENGINE = Memory;
INSERT INTO t_replace_a (* APPLY(x -> t_replace_a.*) REPLACE(a AS a)) VALUES (10); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
DROP TABLE t_replace_a;
