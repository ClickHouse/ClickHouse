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


-- A generated alias must not hide a source column used in another aggregate.
datatable(x: long, sum_x1: long) [1, 10, 2, 20]
| summarize sum(x), sum(x), sum(sum_x1)
| project sum_x, sum_x2, sum_sum_x1;

-- Reserve identifiers nested in aggregate expressions too.
datatable(x: long, sum_x1: long) [1, 10, 2, 20]
| summarize sum(x), sum(x), sum(sum_x1 + 1)
| project sum_x, sum_x2, sum_;

-- A computed grouping key must not hide a column read by an aggregate.
datatable(x: long, x1: long) [1, 10, 2, 20]
| summarize sum(x1) by x, x - 1
| sort by x asc
| project x, x2, sum_x1;


-- A computed key alone keeps the source column name as its default.
datatable(x: long) [1, 2]
| summarize count() by x - 1
| sort by x asc
| project x, count_;

-- A WHERE column must not be shadowed by a generated aggregate name.
datatable(count_1: long) [0, 1]
| where count_1 == 1
| summarize count(), count()
| project count_, count_2;

-- The WHERE column can also be nested inside an expression.
datatable(count_1: long) [0, 1]
| where count_1 + 1 == 2
| summarize count(), count()
| project count_, count_2;

-- Computed keys put WHERE in an inner SELECT, so it cannot rename the key.
datatable(x: long) [1, 2]
| where x > 0
| summarize count() by x - 1
| sort by x asc
| project x, count_;

-- An aggregate that reads x still prevents a computed key from shadowing x.
datatable(x: long) [1, 2]
| summarize total = sum(x) by x - 1
| sort by x1 asc
| project x1, total;

SET dialect = 'clickhouse';
