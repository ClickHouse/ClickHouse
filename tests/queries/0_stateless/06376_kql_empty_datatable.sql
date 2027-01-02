-- An empty `datatable` has the declared columns and no rows.

SET enable_kusto_dialect = 1;
SET dialect = 'kusto';

datatable(x: long) [] | count;
datatable(x: long) [] | project x;
datatable(x: long) [] | union (datatable(x: long) [5]);
datatable(x: long, s: string) [] | extend y = x + 1 | count;
datatable(x: long) [1, 2] | count;
