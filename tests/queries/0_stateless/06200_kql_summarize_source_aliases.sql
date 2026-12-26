SET enable_kusto_dialect = 1;
SET dialect = 'kusto';

-- Default computed-key names cannot replace columns read by aggregates.
datatable(x: long) [1, 3, 12, 15]
| summarize max(x), count_distinct(x) by bin(x, 10)
| sort by x asc
| project x, max_x, count_distinct_x;

-- An explicit computed key with the same name as its input behaves the same.
datatable(x: long) [1, 3, 12, 15]
| summarize max(x), count_distinct(x) by x = bin(x, 10)
| sort by x asc
| project x, max_x, count_distinct_x;

-- Different key name is the control case.
datatable(x: long) [1, 3, 12, 15]
| summarize max(x), count_distinct(x) by b = bin(x, 10)
| sort by b asc
| project b, max_x, count_distinct_x;

-- Aggregate result names cannot shadow their own input columns.
datatable(x: long) [1, 3, 12, 15]
| summarize x = max(x), low = min(x) by b = bin(x, 10)
| sort by b asc
| project b, x, low;

-- Bare keys remain accessible after the output projection.
datatable(x: long) [1, 3, 12, 15]
| summarize max(x) by x
| sort by x asc
| project x, max_x;

-- Internal aggregate aliases cannot capture referenced source columns.
datatable(x: long, __kql_aggregate_1: long) [1, 100, 3, 200, 12, 300, 15, 400]
| summarize top = max(x), total = sum(__kql_aggregate_1) by b = bin(x, 10)
| sort by b asc
| project b, top, total;

-- Internal grouping aliases cannot capture referenced source columns.
datatable(__kql_groupkey_1: long) [1, 3, 12, 15]
| summarize top = max(__kql_groupkey_1) by b = bin(__kql_groupkey_1, 10)
| sort by b asc
| project b, top;

-- Public output aliases cannot capture the internal grouping names.
datatable(x: long) [1, 3, 12, 15]
| summarize __kql_groupkey_1 = max(x) by b = bin(x, 10)
| sort by b asc
| project b, __kql_groupkey_1;

-- A preceding filter must not resolve to an internal aggregate alias.
datatable(__kql_aggregate_1: long) [0, 1]
| where __kql_aggregate_1 == 1
| summarize count()
| project count_;

-- This also applies to ungrouped aggregate aliases.
datatable(x: long) [1, 3, 12, 15]
| summarize x = max(x), low = min(x)
| project x, low;

-- An unreferenced input column with an internal name must not collide with a computed key.
datatable(x: long, __kql_groupkey_1: long) [1,101, 3,103, 12,112, 15,115]
| summarize max(x) by b = bin(x, 10)
| sort by b asc
| project b, max_x;

SET dialect = 'clickhouse';
