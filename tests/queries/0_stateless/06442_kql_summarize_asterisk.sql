SET enable_kusto_dialect = 1;
SET dialect = 'kusto';

print x = 1 | summarize *; -- { clientError SYNTAX_ERROR }
print x = 1 | summarize * by x; -- { clientError SYNTAX_ERROR }
print x = 1 | summarize count(), *; -- { clientError SYNTAX_ERROR }
print x = 1 | summarize by *; -- { clientError SYNTAX_ERROR }
print x = 1 | summarize count() by x, *; -- { clientError SYNTAX_ERROR }

datatable(x: long) [1, 3] | project * | summarize total = sum(x * 2);

SET dialect = 'clickhouse';
