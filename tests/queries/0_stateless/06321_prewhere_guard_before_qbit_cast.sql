-- A PREWHERE condition runs only on the rows that the conditions written before it pass, also when it is a cast between `QBit`
-- types: `accurateCast` rejects the 1000 of the row that its guard removes, and the plain `CAST` rejects the `inf` of such a row.

DROP TABLE IF EXISTS qbit_guard;
CREATE TABLE qbit_guard (q QBit(Float64, 1)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO qbit_guard SELECT CAST([if(number = 0, 1., 1000.)] AS QBit(Float64, 1)) FROM numbers(2);

-- Without short-circuit evaluation, only a read step of its own keeps the cast behind the guard.
SELECT count() FROM qbit_guard
PREWHERE q != CAST([1000.] AS QBit(Float64, 1))
    AND accurateCast(q, 'QBit(Int8, 1)') = CAST([1] AS QBit(Int8, 1))
SETTINGS short_circuit_function_evaluation = 'disable', enable_multiple_prewhere_read_steps = 1,
    optimize_move_to_prewhere = 0, use_skip_indexes = 0, parquet_adaptive_prewhere_step_order = 0;

TRUNCATE TABLE qbit_guard;
INSERT INTO qbit_guard SELECT CAST([if(number = 0, 1., inf)] AS QBit(Float64, 1)) FROM numbers(2);

SELECT count() FROM qbit_guard
PREWHERE q != CAST([inf] AS QBit(Float64, 1))
    AND CAST(q AS QBit(Int8, 1)) = CAST([1] AS QBit(Int8, 1))
SETTINGS short_circuit_function_evaluation = 'disable', enable_multiple_prewhere_read_steps = 1,
    optimize_move_to_prewhere = 0, use_skip_indexes = 0;

DROP TABLE qbit_guard;
