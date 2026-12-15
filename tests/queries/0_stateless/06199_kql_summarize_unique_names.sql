SET enable_kusto_dialect = 1;
SET dialect = 'kusto';

-- Two unnamed aggregates based on expressions need different output names.
datatable(x: long) [1, 2, 3]
| summarize sum(x + 1), sum(x + 2)
| project sum_, sum_1;

-- Repeated count() calls also need distinct names.
datatable(x: long) [1, 2, 3]
| summarize count(), count()
| project count_, count_1;

-- A computed key must not shadow a bare source column.
datatable(x: long) [1, 2, 3]
| summarize count() by x, x - 1
| sort by x asc
| project x, x1, count_;

-- The bare column must keep its name even when it comes second.
datatable(x: long) [1, 2, 3]
| summarize count() by x - 1, x
| sort by x asc
| project x1, x, count_;

-- Explicit aliases take priority over names generated for earlier expressions.
datatable(x: long) [1, 2, 3]
| summarize sum(x + 1), sum_1 = sum(x + 2), sum_ = sum(x)
| project sum_2, sum_, sum_1;

SET dialect = 'clickhouse';
