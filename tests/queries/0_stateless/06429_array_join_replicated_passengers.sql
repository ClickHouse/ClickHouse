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
