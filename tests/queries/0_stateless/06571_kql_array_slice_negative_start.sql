SET enable_kusto_dialect = 1;
SET least_greatest_legacy_null_behavior = 0;
SET dialect = 'kusto';

-- A slice can overlap the array or fall entirely before it.
print array_slice(dynamic([1, 2, 3]), -5, 1);
print array_slice(dynamic([1, 2, 3]), -5, -4);

-- A NULL start must not become zero.
print array_slice(dynamic([1, 2, 3]), int(null), 1);

datatable(s:int) [-4, -3, -2]
| project s, sliced = array_slice(dynamic([1, 2, 3]), s, -2)
| sort by s asc;

SET dialect = 'clickhouse';
