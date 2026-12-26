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
