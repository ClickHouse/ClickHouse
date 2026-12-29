SET enable_kusto_dialect = 1;
SET dialect = 'kusto';

-- The delimiter form of `strrep` must read `x` from the input, even inside an expression.
datatable(x: string, n: int) ['cat', 2, 'dog', 3]
| project x, repeated = strrep(x, n, '-'), nested = strrep(strcat(x, '!'), 2, '/')
| sort by x asc;

SET dialect = 'clickhouse';
