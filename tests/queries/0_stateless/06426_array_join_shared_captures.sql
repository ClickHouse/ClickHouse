CREATE TEMPORARY TABLE aj_captures (a Array(UInt64), b Array(UInt64)) ENGINE = Memory;
INSERT INTO aj_captures SELECT range(8000), range(4000);

SELECT sum(if(x != 1, length(arrayConcat(a, a)), 0))
FROM aj_captures ARRAY JOIN a AS x SETTINGS max_memory_usage = '100Mi';

SELECT sum(if(x != 1, length(arrayConcat(a, b)), 0))
FROM aj_captures ARRAY JOIN a AS x SETTINGS max_memory_usage = '100Mi';

SELECT sum(if(x != 1, length(arraySort(a)) + arraySort(a)[1], 0))
FROM aj_captures ARRAY JOIN a AS x SETTINGS max_memory_usage = '100Mi';

-- Each nested branch filters its captures independently.
SELECT sum(if(x != 1, length(arrayConcat(arraySort(a), arraySort(b))), 0))
FROM aj_captures ARRAY JOIN a AS x SETTINGS max_memory_usage = '100Mi';

SELECT x, arraySort(groupArray(if(x != 1, arraySum(arrayConcat(arraySort(a), arraySort(b))), 0)))
FROM values('a Array(UInt64), b Array(UInt64)', ([2,1], [10]), ([2,3], [20]), ([1], [30]), ([], [40]))
ARRAY JOIN a AS x GROUP BY x ORDER BY x
SETTINGS short_circuit_function_evaluation = 'force_enable', enable_lazy_columns_replication = 1;
