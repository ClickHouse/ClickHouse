-- PREWHERE and row policy steps of the Parquet reader use short_circuit_function_evaluation,
-- so a division is not evaluated on the rows its guard rejects.
-- https://github.com/ClickHouse/ClickHouse/issues/144521
DROP TABLE IF EXISTS t_06386;
CREATE TABLE t_06386 (id UInt32, payload String) ENGINE = File(Parquet);
INSERT INTO t_06386 VALUES (0, 'zero'), (1, 'one'), (2, 'two');
SET short_circuit_function_evaluation = 'enable';

SELECT payload FROM t_06386 PREWHERE if(id = 0, 0, intDiv(10, id)) > 1 ORDER BY payload;
SELECT payload FROM t_06386 PREWHERE id = 0 OR intDiv(10, id) > 5 ORDER BY payload;
SELECT payload FROM t_06386 WHERE if(id = 0, 0, intDiv(10, id)) > 1 ORDER BY payload SETTINGS optimize_move_to_prewhere = 1;

CREATE ROW POLICY OR REPLACE p_06386 ON t_06386 USING if(id = 0, 0, intDiv(10, id)) > 1 TO ALL;
SELECT payload FROM t_06386 ORDER BY payload;
DROP ROW POLICY p_06386 ON t_06386;
DROP TABLE t_06386;
