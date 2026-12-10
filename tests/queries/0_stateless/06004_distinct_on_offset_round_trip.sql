DROP VIEW IF EXISTS v_distinct_on_offset;
DROP TABLE IF EXISTS t_distinct_on_offset;
CREATE TABLE t_distinct_on_offset (a UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_distinct_on_offset SELECT number % 5 FROM numbers(100);

-- A standalone OFFSET after DISTINCT ON is formatted after LIMIT 1 BY and must parse back.
SELECT formatQuerySingleLine(formatQuerySingleLine('SELECT DISTINCT ON (a) a FROM t ORDER BY a OFFSET 1'));
SELECT formatQuerySingleLine(formatQuerySingleLine('SELECT a FROM t ORDER BY a LIMIT 1, 2 BY a OFFSET 3'));

SELECT DISTINCT ON (a) a FROM t_distinct_on_offset ORDER BY a OFFSET 1;
SELECT a FROM t_distinct_on_offset ORDER BY a LIMIT 1 BY a OFFSET 1;
SELECT a FROM t_distinct_on_offset ORDER BY a LIMIT 1 OFFSET 1 BY a;

CREATE VIEW v_distinct_on_offset AS SELECT DISTINCT ON (a) a FROM t_distinct_on_offset ORDER BY a OFFSET 1;
DETACH TABLE v_distinct_on_offset;
ATTACH TABLE v_distinct_on_offset;
SELECT a FROM v_distinct_on_offset ORDER BY a;

SELECT DISTINCT ON (a) a FROM remote('127.0.0.{1,2}', currentDatabase(), t_distinct_on_offset) ORDER BY a OFFSET 1;

SELECT a FROM t_distinct_on_offset LIMIT 1 BY a OFFSET 1 LIMIT 2; -- { clientError SYNTAX_ERROR }

DROP VIEW v_distinct_on_offset;
DROP TABLE t_distinct_on_offset;
