-- A column named `on` is stored without quotes, so after SELECT DISTINCT the word ON starts the DISTINCT ON clause
-- only if a list in parentheses follows. A function named `on` keeps its quotes.

SELECT 'The formatted text parses back';
SELECT formatQuerySingleLine(formatQuerySingleLine('SELECT DISTINCT `on` FROM t'));
SELECT formatQuerySingleLine(formatQuerySingleLine('SELECT DISTINCT `On`, b FROM t'));
SELECT formatQuerySingleLine(formatQuerySingleLine('SELECT DISTINCT `on`.x + 1 AS y FROM t'));
SELECT formatQuerySingleLine(formatQuerySingleLine('SELECT DISTINCT `on`[1] FROM t'));
SELECT formatQuerySingleLine(formatQuerySingleLine('SELECT DISTINCT `on`(a) + 1 FROM t'));

SELECT 'DISTINCT ON with a list is still the clause';
SELECT formatQuerySingleLine('SELECT DISTINCT ON (a) b FROM t');
SELECT formatQuerySingleLine('SELECT DISTINCT on(on) on, b FROM t');

SELECT 'A view keeps its meaning after it is loaded from the stored definition';
DROP VIEW IF EXISTS v_distinct_column_on;
DROP VIEW IF EXISTS v_distinct_function_on;
DROP TABLE IF EXISTS t_distinct_on_name;

CREATE TABLE t_distinct_on_name (`on` UInt8, b UInt8) ENGINE = MergeTree ORDER BY b;
INSERT INTO t_distinct_on_name VALUES (1, 2), (1, 3), (2, 4);

CREATE VIEW v_distinct_column_on AS SELECT DISTINCT `on` FROM t_distinct_on_name;
CREATE VIEW v_distinct_function_on AS WITH (x -> x) AS `on` SELECT DISTINCT `on`(b) + 1 AS r FROM t_distinct_on_name;

DETACH TABLE v_distinct_column_on;
ATTACH TABLE v_distinct_column_on;
DETACH TABLE v_distinct_function_on;
ATTACH TABLE v_distinct_function_on;

SELECT * FROM v_distinct_column_on ORDER BY ALL;
SELECT * FROM v_distinct_function_on ORDER BY ALL;

DROP VIEW v_distinct_column_on;
DROP VIEW v_distinct_function_on;
DROP TABLE t_distinct_on_name;
