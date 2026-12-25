SET max_memory_usage = '100Mi', max_threads = 1, enable_lazy_columns_replication = 1;
CREATE TEMPORARY TABLE aj_mixed (items Array(UInt64));
INSERT INTO aj_mixed SELECT if(number = 0, [], range(8000)) FROM numbers(2);
SELECT sum(if(item != 1, length(arrayConcat(arraySort(items), items)), 0))
FROM aj_mixed ARRAY JOIN items AS item SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT sum(length(arrayConcat(arraySort(items), items))) FROM aj_mixed ARRAY JOIN items AS item;

CREATE TEMPORARY TABLE aj_capture (items Array(UInt64), id UInt64);
INSERT INTO aj_capture SELECT range(8000), 1;
SELECT sum(length(arrayMap(v -> v + id, items))) FROM aj_capture ARRAY JOIN items AS item;
SELECT sum(if(item != 1, length(arrayMap(v -> v + id, items)), 0))
FROM aj_capture ARRAY JOIN items AS item SETTINGS short_circuit_function_evaluation = 'force_enable';
-- Changing captures must distinguish runs even within the same source array.
CREATE TEMPORARY TABLE aj_keys (items Array(UInt64), ids Array(UInt64));
INSERT INTO aj_keys VALUES ([10,20,30,40], [1,1,2,1]);
SELECT arrayMap(v -> v + id, items)[1] FROM aj_keys ARRAY JOIN ids AS id;

-- The fused element filter does not read the array consumed by the projection.
SELECT sum(length(arrayMap(v -> v + id, items)))
FROM aj_capture ARRAY JOIN items AS item WHERE item != 1;

-- Joined columns must resume at the same element across window boundaries.
CREATE TEMPORARY TABLE ordered_arrays (a Array(UInt64), b Array(UInt64), id UInt64);
INSERT INTO ordered_arrays SELECT range(8000), range(10000, 18000), 1;
SELECT count(), sum(x), sum(y), countIf(y != x + 10000), sum(length(arrayMap(v -> v + id, a)))
FROM ordered_arrays ARRAY JOIN a AS x, b AS y SETTINGS max_memory_usage = '100Mi';
