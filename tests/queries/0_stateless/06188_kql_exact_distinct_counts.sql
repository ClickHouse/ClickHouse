SET enable_kusto_dialect = 1;
SET dialect = 'kusto';

-- Native ClickHouse aggregate calls keep their existing default column names.
datatable(x: long) [1, 2, 2, 3]
| summarize uniqExact(x), uniqExactIf(x, x > 1)
| project uniqExact_x, uniqExactIf_x;

-- Native and KQL spellings can appear together without alias collisions.
datatable(x: long) [1, 2, 2, 3]
| summarize count_distinct(x), count_distinctif(x, x > 1), uniqExact(x), uniqExactIf(x, x > 1)
| project count_distinct_x, count_distinctif_x, uniqExact_x, uniqExactIf_x;

-- Parentheses, unary plus, and case folding preserve the KQL default names.
datatable(x: long) [1, 2, 2, 3]
| summarize +(COUNT_DISTINCT(x)), ((count_distinctif(x, x > 1)))
| project count_distinct_x, count_distinctif_x;

-- Explicit aliases take precedence over generated names.
datatable(x: long) [1, 2, 2, 3]
| summarize total = count_distinct(x), selected = count_distinctif(x, x > 1)
| project total, selected;

-- User-defined functions can shadow the KQL names and return native aggregates.
let count_distinct = () { uniqExact(x) };
datatable(x: long) [1, 2, 2, 3]
| summarize count_distinct()
| project uniqExact_x;

let count_distinctif = () { uniqExactIf(x, x > 1) };
datatable(x: long) [1, 2, 2, 3]
| summarize count_distinctif()
| project uniqExactIf_x;

-- Both cardinalities exceed the sample size used by approximate distinct counts.
range x from 1 to 200000 step 1
| summarize count_distinct(x), count_distinctif(x, x % 2 == 0)
| project count_distinct_x, count_distinctif_x;

SET dialect = 'clickhouse';
