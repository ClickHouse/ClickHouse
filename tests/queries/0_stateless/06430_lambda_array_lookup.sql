-- Tags: no-parallel-replicas
-- Count function calls instead of measuring wall time. Charging the entire
-- capture per index produces thousands of lambda evaluations for each query.
SET max_threads = 1;
SET enable_lazy_columns_replication = 1;
SET log_queries = 1;
SET log_queries_probability = 1;
SET log_queries_min_query_duration_ms = 0;
SET log_profile_events = 1;

CREATE TEMPORARY TABLE captured_array (a Array(UInt64), s Array(String));
INSERT INTO captured_array SELECT range(100000), arrayMap(x -> toString(x), range(20000));

SELECT arraySum(arrayMap(i -> a[i], range(1, 100001))) FROM captured_array
SETTINGS log_comment = '06430_numeric';
SELECT arraySum(arrayMap(i -> a[i + 1], range(100000))) FROM captured_array
SETTINGS log_comment = '06430_computed';
SELECT arraySum(arrayMap(i -> a[i * 2 + 1], range(50000))) FROM captured_array
SETTINGS log_comment = '06430_stride';
SELECT arraySum(arrayMap(i -> length(s[i]), range(1, 20001))) FROM captured_array
SETTINGS log_comment = '06430_string';

SELECT arraySum(arrayMap(i -> arraySlice(a, i, 1)[1], range(1, 100001))) FROM captured_array
SETTINGS log_comment = '06430_slice';

SELECT arraySum(arrayMap(i -> arraySlice(a, i, 2)[1], range(1, 100001))) FROM captured_array
SETTINGS log_comment = '06430_slice_two';
SELECT arraySum(arrayMap(i -> arraySlice(a, i, 7)[1] + arraySlice(a, i, 3)[1], range(1, 100001))) FROM captured_array
SETTINGS log_comment = '06430_slice_multiple';

SELECT arraySum(arrayMap(i -> length(arraySlice(s, i, 2)[1]), range(1, 20001))) FROM captured_array
SETTINGS log_comment = '06430_string_slice';

-- Check the second element at changing offsets, including the nullable source's null map.
CREATE TEMPORARY TABLE fixed_slices (f Array(FixedString(16)), n Array(Nullable(UInt64)));
INSERT INTO fixed_slices SELECT arrayMap(x -> toFixedString(toString(x), 16), range(50000)),
    arrayMap(x -> if(x % 2, x, NULL), range(50000));
SELECT arraySum(arrayMap(i -> arraySlice(f, i, 2)[2] = toFixedString(toString(i), 16), range(1, 50000)))
FROM fixed_slices SETTINGS log_comment = '06430_fixed_slice';
SELECT arraySum(arrayMap(i -> ifNull(arraySlice(n, i, 2)[2], 1), range(1, 50000)))
FROM fixed_slices SETTINGS log_comment = '06430_nullable_slice';

CREATE TEMPORARY TABLE variable_slices (a Array(Array(UInt64)), s Array(Nullable(String)));
INSERT INTO variable_slices SELECT arrayMap(x -> [x], range(100000)),
    arrayMap(x -> if(x % 2, toString(x), NULL), range(100000));
SELECT arraySum(arrayMap(i -> arraySlice(a, i, 2)[2][1], range(1, 100000)))
FROM variable_slices SETTINGS log_comment = '06430_nested_slice';
SELECT arraySum(arrayMap(i -> ifNull(arraySlice(s, i, 2)[2], '') = toString(i), range(1, 100000)))
FROM variable_slices SETTINGS log_comment = '06430_nullable_string_slice';

CREATE TEMPORARY TABLE captured_lc (s Array(LowCardinality(String)));
INSERT INTO captured_lc SELECT arrayMap(x -> toString(x), range(100000));
SELECT arraySum(arrayMap(i -> length(s[i]), range(1, 100001)))
FROM captured_lc SETTINGS max_memory_usage = '100Mi', log_comment = '06430_low_cardinality';

SELECT arraySum(arrayMap(i -> length(arraySlice(s, i, 2)[1]), range(1, 100001)))
FROM captured_lc SETTINGS max_memory_usage = '100Mi', log_comment = '06430_low_cardinality_slice';

-- ARRAY JOIN supplies a replicated capture and a different index shift for each pass.
CREATE TEMPORARY TABLE captured_join (a Array(UInt64), r Array(UInt64));
INSERT INTO captured_join SELECT range(50000), [0, 1];
SELECT sum(arraySum(arrayMap(i -> a[i + x], range(1, 50000))))
FROM captured_join ARRAY JOIN r AS x
SETTINGS max_memory_usage = '100Mi', log_comment = '06430_replicated';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, argMax(ProfileEvents['FunctionExecute'], event_time_microseconds) BETWEEN 1 AND 100
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish'
    AND log_comment IN ('06430_computed', '06430_fixed_slice', '06430_low_cardinality', '06430_low_cardinality_slice', '06430_replicated', '06430_nested_slice', '06430_nullable_slice',
        '06430_nullable_string_slice', '06430_numeric', '06430_slice', '06430_slice_two', '06430_slice_multiple', '06430_stride', '06430_string', '06430_string_slice')
GROUP BY log_comment ORDER BY log_comment;

-- A second use of the same capture can materialize it for each generated index.
SELECT arraySum(arrayMap(i -> a[i] + length(arrayConcat(a, [i])), range(1, 501)))
FROM captured_array SETTINGS max_memory_usage = '100Mi';
SELECT arraySum(arrayMap(i -> a[i + 1] + length(arrayConcat(a, [i + 1])), range(500)))
FROM captured_array SETTINGS max_memory_usage = '100Mi';

-- The slice result itself or a second consumer can still expand the capture.
SELECT arraySum(arrayMap(i -> arraySlice(a, i, 90000)[1], range(1, 501)))
FROM captured_array SETTINGS max_memory_usage = '100Mi';
SELECT arraySum(arrayMap(i -> arraySlice(a, i, 2)[1] + length(arrayConcat(a, [i])), range(1, 501)))
FROM captured_array SETTINGS max_memory_usage = '100Mi';

-- Multiplying the length by sizeof(UInt64) would wrap to 16 bytes.
SELECT arraySum(arrayMap(i -> arraySlice(a, i, 2305843009213693954)[1], range(1, 501)))
FROM captured_array SETTINGS max_memory_usage = '100Mi';
SELECT arraySum(arrayMap(i -> arraySlice(a, i, -1)[1], range(1, 501)))
FROM captured_array SETTINGS max_memory_usage = '100Mi';
SELECT arraySum(arrayMap(i -> length(arraySlice(a, i, 0)), range(1, 501)))
FROM captured_array;

-- Both starting positions include the long string despite a tiny average element size.
CREATE TEMPORARY TABLE skewed_strings (s Array(String));
INSERT INTO skewed_strings SELECT arrayPushBack(arrayWithConstant(10000, ''), repeat('xx', 524288));
SELECT arraySum(arrayMap(i -> length(arraySlice(s, 10001 - i % 2, 2)[1]), range(256)))
FROM skewed_strings SETTINGS max_memory_usage = '100Mi';
INSERT INTO skewed_strings VALUES ([]), (['a', 'bbb']);
SELECT arrayMap(i -> arraySlice(s, i, 2), [-1, 1, 3])
FROM skewed_strings WHERE length(s) < 3 ORDER BY length(s);

-- Repeated overlapping slices include the same large entry, even with many tiny neighbors.
CREATE TEMPORARY TABLE skewed_variable (a Array(Array(UInt64)), s Array(Nullable(String)));
INSERT INTO skewed_variable SELECT arrayPushBack(arrayWithConstant(10000, emptyArrayUInt64()), range(131072)),
    arrayPushBack(arrayWithConstant(10000, CAST(NULL AS Nullable(String))), repeat('xx', 524288));
SELECT arraySum(arrayMap(i -> length(arraySlice(a, 10001 - i % 2, 2)[1]), range(256)))
FROM skewed_variable SETTINGS max_memory_usage = '100Mi';
SELECT arraySum(arrayMap(i -> length(ifNull(arraySlice(s, 10001 - i % 2, 2)[1], '')), range(256)))
FROM skewed_variable SETTINGS max_memory_usage = '100Mi';

-- Repeated lookups must also bound the decoded strings consumed by length.
CREATE TEMPORARY TABLE large_lc (s Array(LowCardinality(String)));
INSERT INTO large_lc SELECT [repeat('xx', 524288)];
SELECT arraySum(arrayMap(i -> length(s[1 + i % 2]), range(256)))
FROM large_lc SETTINGS max_memory_usage = '100Mi';
-- The second joined row repeats the same large decoded value.
SELECT sum(arraySum(arrayMap(i -> length(arraySlice(s, 1 + (i + x) % 2, 2)[1]), range(256))))
FROM large_lc ARRAY JOIN [0, 1] AS x SETTINGS max_memory_usage = '100Mi';
SELECT arrayMap(i -> isNull(arrayElementOrNull(s, i)), [-1, 0, 2]) FROM large_lc;
