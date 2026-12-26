-- https://github.com/ClickHouse/ClickHouse/issues/143682
-- An `AND` comparison chain infers a bound for the other `JOIN` side by parsing the string as the comparison does.

SET enable_analyzer = 1;
SET cast_string_to_date_time_mode = 'best_effort';
SET date_time_input_format = 'basic';

DROP TABLE IF EXISTS t1_06348;
DROP TABLE IF EXISTS t2_06348;

CREATE TABLE t1_06348 (d DateTime('UTC')) ENGINE = Memory;
CREATE TABLE t2_06348 (d DateTime('UTC')) ENGINE = Memory;
INSERT INTO t1_06348 VALUES ('2026-01-02 00:00:00');
INSERT INTO t2_06348 VALUES ('2026-01-02 00:00:00');

SELECT count() FROM t1_06348 INNER JOIN t2_06348 ON t1_06348.d = t2_06348.d AND t1_06348.d = '20260102' SETTINGS optimize_and_compare_chain = 0;
SELECT count() FROM t1_06348 INNER JOIN t2_06348 ON t1_06348.d = t2_06348.d AND t1_06348.d = '20260102' SETTINGS optimize_and_compare_chain = 1;
SELECT count() FROM t1_06348 INNER JOIN t2_06348 ON t1_06348.d = t2_06348.d AND t1_06348.d <= '20260102' SETTINGS optimize_and_compare_chain = 1;

DROP TABLE t1_06348;
DROP TABLE t2_06348;
