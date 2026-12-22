SET engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06738.parquet', Parquet, 'id UInt32, payload String')
VALUES (0, 'zero'), (1, 'one'), (2, 'two');

SELECT payload FROM file(currentDatabase() || '_06738.parquet', Parquet)
PREWHERE if(id = 0, 0, intDiv(10, id)) > 1
ORDER BY payload
SETTINGS short_circuit_function_evaluation = 'enable';

SELECT payload FROM file(currentDatabase() || '_06738.parquet', Parquet)
PREWHERE id = 0 OR intDiv(10, id) > 5
ORDER BY payload
SETTINGS short_circuit_function_evaluation = 'enable';

SELECT payload FROM file(currentDatabase() || '_06738.parquet', Parquet)
WHERE if(id = 0, 0, intDiv(10, id)) > 1
ORDER BY payload
SETTINGS short_circuit_function_evaluation = 'enable', optimize_move_to_prewhere = 1;
