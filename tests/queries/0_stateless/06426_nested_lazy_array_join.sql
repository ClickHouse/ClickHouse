DROP TABLE IF EXISTS aj_nested_lazy;
CREATE TABLE aj_nested_lazy (items Array(UInt64)) ENGINE = Memory;
INSERT INTO aj_nested_lazy SELECT range(8000);

SELECT sum(if(item != 1, length(arraySort(items)), 0))
FROM aj_nested_lazy ARRAY JOIN items AS item
SETTINGS short_circuit_function_evaluation = 'enable', max_memory_usage = '100Mi';

SELECT sum(if(item != 1, length(arrayMap(x -> x + 1, items)), 0))
FROM aj_nested_lazy ARRAY JOIN items AS item
SETTINGS short_circuit_function_evaluation = 'enable', max_memory_usage = '100Mi';

DROP TABLE aj_nested_lazy;
