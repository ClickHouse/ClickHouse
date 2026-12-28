-- Tags: no-parallel-replicas
SET enable_lazy_columns_replication = 1;

CREATE TEMPORARY TABLE aj_discarded (items Array(UInt64), other Array(UInt64), tz String);
INSERT INTO aj_discarded VALUES ([], [1, 2], 'Invalid/Timezone');
SELECT item, formatDateTime(toDateTime(0), '%F', tz)
FROM aj_discarded ARRAY JOIN other AS o ARRAY JOIN items AS item
SETTINGS enable_lazy_columns_replication = 1;

CREATE TEMPORARY TABLE aj_repeated (items Array(UInt64), other Array(UInt64), s String);
INSERT INTO aj_repeated SELECT range(1000), [1, 2], repeat('a', 256);
SELECT sum(length(arrayMap(v -> substring(s, v + 1, 1), items)))
FROM aj_repeated ARRAY JOIN other AS o ARRAY JOIN items AS item
SETTINGS max_memory_usage = '100Mi';

CREATE TEMPORARY TABLE aj_sort_work (items Array(UInt64));
INSERT INTO aj_sort_work SELECT range(50000);
SELECT sum(arraySort(x -> -toInt64(x), items)[1])
FROM aj_sort_work ARRAY JOIN items AS item
SETTINGS max_threads = 1;

-- Sort once per source row even when the sum also uses the joined element.
SELECT sum(arraySort(x -> -toInt64(x), items)[1] + item)
FROM aj_sort_work ARRAY JOIN items AS item
SETTINGS max_threads = 1;

-- Repeating the reverse sort across join windows causes thousands of calls.
SELECT sum(arrayReverseSort(items)[1] + item)
FROM aj_sort_work ARRAY JOIN items AS item
SETTINGS max_threads = 1, log_queries = 1, log_queries_probability = 1,
    log_queries_min_query_duration_ms = 0, log_profile_events = 1, log_comment = '06429_reverse_sort';

-- Keep the condition per element, but sort the numeric input once per row.
SELECT sum(if(item % 2, arrayReverseSort(items)[1], 0))
FROM aj_sort_work ARRAY JOIN items AS item
SETTINGS max_threads = 1, log_queries = 1, log_queries_probability = 1,
    log_queries_min_query_duration_ms = 0, log_profile_events = 1, log_comment = '06429_guarded_sort';

-- A reduction must run once even when another expression needs the joined element.
SELECT sum(arrayMax(items)), sum(arrayMax(items) + item)
FROM aj_sort_work ARRAY JOIN items AS item
SETTINGS max_threads = 1, log_queries = 1, log_queries_probability = 1,
    log_queries_min_query_duration_ms = 0, log_profile_events = 1, log_comment = '06429_max';

-- Independent reductions must not repeat across windows of a multi-column join.
CREATE TEMPORARY TABLE aj_multi (a Array(UInt64), b Array(UInt64));
INSERT INTO aj_multi SELECT range(100000), range(1, 100001);
SELECT sum(arrayMax(a))
FROM aj_multi ARRAY JOIN a AS x, b AS y
SETTINGS max_threads = 1, log_queries = 1, log_queries_probability = 1,
    log_queries_min_query_duration_ms = 0, log_profile_events = 1, log_comment = '06429_multi';

-- Keep both joined elements live so the planner cannot prune either array.
SELECT sum(arrayMax(a) + x + y)
FROM aj_multi ARRAY JOIN a AS x, b AS y
SETTINGS max_threads = 1, log_queries = 1, log_queries_probability = 1,
    log_queries_min_query_duration_ms = 0, log_profile_events = 1, log_comment = '06429_multi_mixed';

-- LEFT preserves the empty row while sorting once per input row.
INSERT INTO aj_sort_work VALUES ([]);
SELECT count(), sum(arrayReverseSort(items)[1] + item)
FROM aj_sort_work LEFT ARRAY JOIN items AS item
SETTINGS max_threads = 1, log_queries = 1, log_queries_probability = 1,
    log_queries_min_query_duration_ms = 0, log_profile_events = 1, log_comment = '06429_left_sort';

SELECT sum(arrayReverseSort(a)[1] + x + y)
FROM aj_multi LEFT ARRAY JOIN a AS x, b AS y
SETTINGS max_threads = 1, log_queries = 1, log_queries_probability = 1,
    log_queries_min_query_duration_ms = 0, log_profile_events = 1, log_comment = '06429_multi_left';

SELECT sum(arrayReverseSort(a)[1] + x + y)
FROM aj_multi ARRAY JOIN a AS x, b AS y
SETTINGS enable_unaligned_array_join = 1, max_threads = 1, log_queries = 1, log_queries_probability = 1,
    log_queries_min_query_duration_ms = 0, log_profile_events = 1, log_comment = '06429_multi_unaligned';

CREATE TEMPORARY TABLE aj_map (m Map(UInt64, UInt64));
INSERT INTO aj_map SELECT mapFromArrays(range(50000), range(50000));
SELECT sum(arrayReverseSort(mapKeys(m))[1] + item.1)
FROM aj_map ARRAY JOIN m AS item
SETTINGS max_threads = 1, log_queries = 1, log_queries_probability = 1,
    log_queries_min_query_duration_ms = 0, log_profile_events = 1, log_comment = '06429_map';

SYSTEM FLUSH LOGS query_log;
SELECT argMax(ProfileEvents['FunctionExecute'], event_time_microseconds) BETWEEN 1 AND 100
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06429_guarded_sort';

SELECT argMax(ProfileEvents['FunctionExecute'], event_time_microseconds) BETWEEN 1 AND 100
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06429_left_sort';

SELECT argMax(ProfileEvents['FunctionExecute'], event_time_microseconds) BETWEEN 1 AND 100
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06429_reverse_sort';

SELECT argMax(ProfileEvents['FunctionExecute'], event_time_microseconds) BETWEEN 1 AND 100
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06429_max';

SELECT argMax(ProfileEvents['FunctionExecute'], event_time_microseconds) BETWEEN 1 AND 100
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06429_map', '06429_multi', '06429_multi_mixed', '06429_multi_left', '06429_multi_unaligned')
GROUP BY log_comment ORDER BY log_comment;

CREATE TEMPORARY TABLE aj_multi_empty (a Array(UInt64), b Array(UInt64), keys Array(UInt64));
INSERT INTO aj_multi_empty VALUES ([], [], [0]), ([1, 2], [3, 4], [2]);
SELECT sum(arrayMap(k -> intDiv(10, k), keys)[1] + y)
FROM aj_multi_empty ARRAY JOIN a AS x, b AS y;

SELECT count(), sum(arrayMax(keys) + x + y)
FROM aj_multi_empty LEFT ARRAY JOIN a AS x, b AS y;

INSERT INTO aj_multi_empty VALUES ([5], [0], [0]);
SELECT sum(if(y = 0, 0, arrayMap(k -> intDiv(10, k), keys)[1]))
FROM aj_multi_empty ARRAY JOIN a AS x, b AS y
SETTINGS short_circuit_function_evaluation = 'force_enable';

SELECT sum(arrayMap(k -> intDiv(10, k), keys)[1])
FROM aj_multi_empty ARRAY JOIN a AS x, b AS y WHERE y != 0;

-- An empty first array must not hide a size error or discard a padded row.
INSERT INTO aj_multi_empty VALUES ([], [6], [1]);
SELECT sum(arrayMax(keys) + x + y) FROM aj_multi_empty ARRAY JOIN a AS x, b AS y; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT sum(arrayMax(keys) + x + y)
FROM aj_multi_empty ARRAY JOIN a AS x, b AS y
SETTINGS enable_unaligned_array_join = 1;

SELECT sum(arrayMax(keys) + x + y)
FROM aj_multi_empty LEFT ARRAY JOIN a AS x, b AS y
SETTINGS enable_unaligned_array_join = 1;

-- Only the all-empty row has a throwing key. Either array can supply the output.
CREATE TEMPORARY TABLE aj_ragged (a Array(UInt64), b Array(UInt64), keys Array(UInt64));
INSERT INTO aj_ragged VALUES ([], [], [0]), ([], [3, 4], [2]), ([5], [], [1]);
SELECT sum(arrayMap(k -> intDiv(10, k), keys)[1] + x + y)
FROM aj_ragged ARRAY JOIN a AS x, b AS y
SETTINGS enable_unaligned_array_join = 1;

SELECT sum(if(y = 0, 0, arrayMap(k -> intDiv(10, k), keys)[1] + x))
FROM aj_ragged LEFT ARRAY JOIN a AS x, b AS y
SETTINGS enable_unaligned_array_join = 1, short_circuit_function_evaluation = 'force_enable';

SELECT sum(arrayMax(keys) + x + y)
FROM aj_ragged LEFT ARRAY JOIN a AS x, b AS y; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

-- A joined element captured by the lambda still requires bounded windows.
CREATE TEMPORARY TABLE aj_dependent (items Array(UInt64));
INSERT INTO aj_dependent SELECT range(8000);
SELECT sum(arrayMap(v -> v + item, items)[1])
FROM aj_dependent ARRAY JOIN items AS item
SETTINGS max_threads = 1, max_memory_usage = '100Mi';

-- A scalar derived from the only passenger array can force materialization.
CREATE TEMPORARY TABLE aj_derived_capture (items Array(UInt64));
INSERT INTO aj_derived_capture SELECT range(8000);
SELECT sum(length(arrayMap(v -> v + arrayMax(items), items)))
FROM aj_derived_capture ARRAY JOIN items AS item
SETTINGS max_threads = 1, max_memory_usage = '100Mi';

-- Fixed-width captures are also replicated for every lambda invocation.
CREATE TEMPORARY TABLE aj_fixed_capture (items Array(UInt64), s FixedString(256));
INSERT INTO aj_fixed_capture SELECT range(1000), repeat('a', 256);
SELECT sum(length(arrayMap(v -> substring(s, v + 1, 1), items)))
FROM aj_fixed_capture ARRAY JOIN items AS item
SETTINGS max_threads = 1, max_memory_usage = '100Mi';

-- The sort reads a different array, including a throwing key on a discarded row.
CREATE TEMPORARY TABLE aj_sort_empty (items Array(UInt64), keys Array(UInt64));
INSERT INTO aj_sort_empty VALUES ([], [0, 1]), ([1, 2], [1, 2]);
SELECT sum(arraySort(x -> intDiv(10, x), keys)[1])
FROM aj_sort_empty ARRAY JOIN items AS item;

-- Skip the discarded row before evaluating the independent sort in a mixed expression.
SELECT sum(arraySort(x -> intDiv(10, x), keys)[1] + item)
FROM aj_sort_empty ARRAY JOIN items AS item;

-- The default element must see an eager exception but can guard a lazy branch.
SELECT sum(arraySort(x -> intDiv(10, x), keys)[1] + item)
FROM aj_sort_empty LEFT ARRAY JOIN items AS item; -- { serverError ILLEGAL_DIVISION }
SELECT sum(if(item = 0, 0, arraySort(x -> intDiv(10, x), keys)[1]))
FROM aj_sort_empty LEFT ARRAY JOIN items AS item
SETTINGS short_circuit_function_evaluation = 'force_enable';

-- A joined element can guard a throwing sort even on a nonempty row.
INSERT INTO aj_sort_empty VALUES ([0], [0, 1]);
SELECT sum(if(item = 0, 0, arraySort(x -> intDiv(10, x), keys)[1]))
FROM aj_sort_empty ARRAY JOIN items AS item
SETTINGS short_circuit_function_evaluation = 'force_enable';

-- The inner lambda replicates s for all 1000 elements of the single subarray.
CREATE TEMPORARY TABLE aj_nested_capture (items Array(Array(UInt64)), r Array(UInt64), s String);
INSERT INTO aj_nested_capture SELECT [range(1000)], range(1000), repeat('a', 256);
SELECT sum(length(arrayMap(a -> arrayMap(v -> substring(s, v + 1, 1), a), items)[1]))
FROM aj_nested_capture ARRAY JOIN r AS item
SETTINGS max_memory_usage = '100Mi', max_threads = 1;

-- The middle lambda sees 1000 arrays across ragged siblings, but only two scalar leaves.
CREATE TEMPORARY TABLE aj_ragged_capture (items Array(Array(Array(UInt64))), r Array(UInt64), s String);
INSERT INTO aj_ragged_capture
SELECT [arrayMap(i -> range(toUInt64(i = 0)), range(400)), [], arrayMap(i -> range(toUInt64(i = 0)), range(600))],
       range(1000), repeat('a', 256);
SELECT sum(arraySum(a -> arraySum(b -> length(substring(s, length(b) + 1, 1)), a), items))
FROM aj_ragged_capture ARRAY JOIN r AS item
SETTINGS max_memory_usage = '100Mi', max_threads = 1;

-- The tuple field carries the inner array's offsets.
CREATE TEMPORARY TABLE aj_tuple_capture
    (a Array(Tuple(Array(UInt64))), r Array(UInt64), s String);
INSERT INTO aj_tuple_capture
SELECT [tuple(range(1000))], range(1000), repeat('a', 256);

SELECT sum(length(arrayMap(a -> arrayMap(v -> substring(s, v + 1, 1), a.1), a)[1]))
FROM aj_tuple_capture ARRAY JOIN r AS item
SETTINGS max_threads = 1, max_memory_usage = '100Mi';

-- Follow both second fields and combine the 400 and 600 elements across siblings.
CREATE TEMPORARY TABLE aj_tuple_paths
    (a Array(Tuple(Array(UInt64), Array(Tuple(UInt64, Array(UInt64))))), r Array(UInt64), s String);
INSERT INTO aj_tuple_paths
SELECT [tuple([0], [tuple(1, range(400)), tuple(2, range(600))])], range(1000), repeat('a', 256);

SELECT sum(arraySum(t -> arraySum(u -> arraySum(v -> length(substring(s, v % 256 + 1, 1)), u.2), t.2), a))
FROM aj_tuple_paths ARRAY JOIN r AS item
SETTINGS max_threads = 1, max_memory_usage = '100Mi';

-- range(n) is evaluated after the join, so no input array describes the lambda's fan-out.
CREATE TEMPORARY TABLE aj_generated (r Array(UInt64), n UInt64, s String);
INSERT INTO aj_generated SELECT range(1000), 1000, repeat('a', 256);
SELECT sum(length(arrayMap(v -> substring(s, v + 1, 1), range(n))))
FROM aj_generated ARRAY JOIN r AS item
SETTINGS max_threads = 1, max_memory_usage = '100Mi';

-- Check capture and argument alignment across empty rows and within a large array.
INSERT INTO aj_generated VALUES ([], 0, 'discarded');
INSERT INTO aj_generated SELECT [0, 1, 2], 40000, repeat('b', 256);
SELECT item, arrayCount((x, y) -> substring(s, x % 256 + 1, 1) = 'b' AND x + y = 39999,
                        range(n * (item = 1)), arrayReverse(range(n * (item = 1))))
FROM aj_generated ARRAY JOIN r AS item WHERE n = 40000 ORDER BY item
SETTINGS max_threads = 1, max_memory_usage = '100Mi';

-- A batch boundary inside one array must not split the sort.
SELECT arraySort(v -> (substring(s, v % 256 + 1, 1), -toInt64(v)), range(n))[1]
FROM aj_generated ARRAY JOIN r AS item WHERE n = 40000 AND item = 1
SETTINGS max_threads = 1, max_memory_usage = '100Mi';

-- The empty join must discard the zero divisor before evaluating the generated array.
SELECT sum(length(arrayMap(v -> substring(s, v + 1, 1), range(intDiv(1000, n)))))
FROM aj_generated ARRAY JOIN r AS item
SETTINGS max_threads = 1;

-- A selected element in the last batch must still throw.
SELECT arraySum(v -> intDiv(length(substring(s, v % 256 + 1, 1)), n - v - 1), range(n))
FROM aj_generated ARRAY JOIN r AS item WHERE n = 40000 AND item = 1
SETTINGS max_threads = 1; -- { serverError ILLEGAL_DIVISION }

-- Length validation precedes projection errors, after LEFT inserts default elements.
SELECT sum(arrayMax(k -> intDiv(10, k), keys) + x + y)
FROM aj_ragged LEFT ARRAY JOIN a AS x, b AS y; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }

CREATE TEMPORARY TABLE aj_single (a Array(UInt64), b Array(UInt64));
INSERT INTO aj_single VALUES ([], [3]), ([4], []), ([], []);
SELECT sum(arrayMax(b) + x + y) FROM aj_single LEFT ARRAY JOIN a AS x, b AS y;

-- Drop empty maps before evaluating the divisor, but validate aligned lengths first.
CREATE TEMPORARY TABLE aj_map_rows (m Map(UInt64, String), a Array(UInt64), d Array(UInt64));
INSERT INTO aj_map_rows VALUES ({}, [], [0]), ({2:'abc'}, [4], [2]);
SELECT sum(arrayMax(k -> intDiv(10, k), d) + item.1 + length(item.2) + x)
FROM aj_map_rows ARRAY JOIN m AS item, a AS x;

INSERT INTO aj_map_rows VALUES ({}, [6], [1]);
SELECT sum(arrayMax(d) + item.1 + x)
FROM aj_map_rows ARRAY JOIN m AS item, a AS x; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT count(), sum(arrayMax(d) + item.1 + x)
FROM aj_map_rows ARRAY JOIN m AS item, a AS x SETTINGS enable_unaligned_array_join = 1;
SELECT count(), sum(arrayMax(d) + item.1 + x)
FROM aj_map_rows LEFT ARRAY JOIN m AS item, a AS x;

-- A unary sort still has to stay guarded when its input can throw.
SELECT sum(if(item = 0, 0, arrayReverseSort(arrayMap(k -> intDiv(10, k), keys))[1]))
FROM aj_sort_empty ARRAY JOIN items AS item
SETTINGS short_circuit_function_evaluation = 'force_enable';

-- Each guarded expression should run in a bounded number of calls even on a large row.
SET max_threads = 1;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_queries_min_query_duration_ms = 0;
SET log_profile_events = 1;
SET short_circuit_function_evaluation = 'force_enable';
SELECT sum(if(item % 2, arrayMax(items), 0))
FROM aj_sort_work ARRAY JOIN items AS item SETTINGS log_comment = '06429_guarded_max';
SELECT sum(if(item % 2, arraySort(x -> -toInt64(x), items)[1], 0))
FROM aj_sort_work ARRAY JOIN items AS item SETTINGS log_comment = '06429_guarded_lambda';
CREATE TEMPORARY TABLE aj_strings (items Array(UInt64), keys Array(String));
INSERT INTO aj_strings SELECT range(50000), arrayMap(x -> toString(x), range(50000));
SELECT countIf(if(item % 2, arraySort(keys)[1], '') = '0')
FROM aj_strings ARRAY JOIN items AS item SETTINGS log_comment = '06429_guarded_string';

CREATE TEMPORARY TABLE aj_nullable (items Array(UInt64), keys Array(Nullable(UInt64)));
INSERT INTO aj_nullable SELECT range(100000), arrayPushBack(range(100000), NULL);
SELECT sum(if(item % 2, arrayMax(keys), 0))
FROM aj_nullable ARRAY JOIN items AS item SETTINGS log_comment = '06429_guarded_nullable';
-- Reverse sort leaves NULL last. The guard must still select individual joined elements.
SELECT sum(if(item % 2, arrayReverseSort(keys)[2], 0))
FROM aj_nullable ARRAY JOIN items AS item SETTINGS log_comment = '06429_guarded_nullable_sort';
SELECT countIf(isNull(if(item % 2, arrayReverseSort(keys)[-1], 0)))
FROM aj_nullable ARRAY JOIN items AS item;

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, argMax(ProfileEvents['FunctionExecute'], event_time_microseconds) BETWEEN 1 AND 100
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('06429_guarded_max', '06429_guarded_nullable', '06429_guarded_nullable_sort', '06429_guarded_lambda', '06429_guarded_string')
GROUP BY log_comment ORDER BY log_comment;

-- A skipped row has a zero key. Selecting that row must still throw.
SELECT sum(if(item = 0, 0, arrayMax(k -> intDiv(10, k), keys)))
FROM aj_sort_empty ARRAY JOIN items AS item;
SELECT sum(if(item = 0, arrayMax(k -> intDiv(10, k), keys), 0))
FROM aj_sort_empty ARRAY JOIN items AS item; -- { serverError ILLEGAL_DIVISION }
INSERT INTO aj_strings VALUES ([0], ['bad']);
SELECT sum(if(item = 0, 0, toUInt64(arraySort(k -> toUInt64(k), keys)[1])))
FROM aj_strings ARRAY JOIN items AS item WHERE length(items) = 1;
