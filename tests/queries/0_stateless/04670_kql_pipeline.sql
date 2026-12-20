-- Core KQL tabular operators.

SET enable_kusto_dialect = 1;
SET prefer_column_name_to_alias = 0;
SET dialect = 'kusto';

print '-- print --';
print 1;
print x = 1, y = 'two';
print 1 + 2 * 3;

print '-- datatable --';
datatable (Name:string, Score:long) ['a', 10, 'b', 20, 'c', 30];

print '-- where --';
datatable (Name:string, Score:long) ['a', 10, 'b', 20, 'c', 30] | where Score > 15;
datatable (Name:string, Score:long) ['a', 10, 'b', 20, 'c', 30] | where Score > 5 | where Name != 'b';

print '-- project --';
datatable (Name:string, Score:long) ['a', 10, 'b', 20] | project Name;
datatable (Name:string, Score:long) ['a', 10, 'b', 20] | project Doubled = Score * 2;

print '-- extend --';
datatable (Name:string, Score:long) ['a', 10, 'b', 20] | extend Doubled = Score * 2;
-- An extend that reuses a name replaces the column rather than duplicating it.
datatable (Name:string, Score:long) ['a', 10] | extend Score = Score + 1;
-- A later operator can refer to a column an earlier extend introduced.
datatable (Name:string, Score:long) ['a', 10, 'b', 20] | extend D = Score * 2 | where D > 25 | project Name, D;

print '-- project-away / project-keep / project-rename --';
datatable (A:long, B:long, C:long) [1, 2, 3] | project-away B;
datatable (A:long, B:long, C:long) [1, 2, 3] | project-keep A, C;
datatable (A:long, B:long) [1, 2] | project-rename Renamed = A;

print '-- sort --';
datatable (N:long) [3, 1, 2] | sort by N;
datatable (N:long) [3, 1, 2] | sort by N asc;
datatable (N:long) [3, 1, 2] | order by N asc;

print '-- take / top --';
datatable (N:long) [3, 1, 2] | sort by N asc | take 2;
datatable (N:long) [3, 1, 2] | top 2 by N;
datatable (N:long) [3, 1, 2] | sort by N asc | limit 1;

print '-- summarize --';
datatable (K:string, V:long) ['a', 1, 'a', 2, 'b', 3] | summarize sum(V) by K | sort by K asc;
datatable (K:string, V:long) ['a', 1, 'a', 2, 'b', 3] | summarize Total = sum(V) by K | sort by K asc;
datatable (K:string, V:long) ['a', 1, 'a', 2, 'b', 3] | summarize count() by K | sort by K asc;
datatable (V:long) [1, 2, 3] | summarize avg(V), min(V), max(V);
-- A filter after summarize applies to the aggregate, like HAVING.
datatable (K:string, V:long) ['a', 1, 'a', 2, 'b', 3] | summarize T = sum(V) by K | where T > 2 | sort by K asc;

print '-- arg_max / arg_min --';
datatable (Score:long, Label:string) [1, 'z', 2, 'a']
| summarize max_label = arg_max(Score, Label), min_label = arg_min(Score, Label);
datatable (G:string, Score:long, Label:string) ['x', 1, 'z', 'x', 2, 'a', 'y', 10, 'b', 'y', 3, 'x']
| summarize max_label = arg_max(Score, Label), min_label = arg_min(Score, Label) by G
| sort by G asc;

-- Unaliased arg_max/arg_min calls with the same return column need distinct selector-based names.
datatable (A:long, B:long, V:long) [1, 2, 10, 2, 1, 20]
| summarize arg_max(A, V), arg_max(B, V)
| project arg_max_A, arg_max_B;
datatable (A:long, B:long, V:long) [1, 2, 10, 2, 1, 20]
| summarize arg_min(A, V), arg_min(B, V)
| project arg_min_A, arg_min_B;

-- Native ClickHouse argMax/argMin use the second argument to choose the row.
-- Their default names must continue to come from the first argument.
print '-- native argMax / argMin --';
datatable (A:long, B:long, V:long) [1, 2, 10, 2, 1, 20]
| summarize argMax(A, V), argMax(B, V)
| project arg_max_A, arg_max_B;
datatable (A:long, B:long, V:long) [1, 2, 10, 2, 1, 20]
| summarize argMin(A, V), argMin(B, V)
| project arg_min_A, arg_min_B;

-- Scalar user-defined functions retain the default names of KQL aggregates they expand.
print '-- UDF arg_max / arg_min --';
let PickMaxA = () { arg_max(A, V) };
let PickMaxB = () { arg_max(B, V) };
datatable (A:long, B:long, V:long) [1, 2, 10, 2, 1, 20]
| summarize PickMaxA(), PickMaxB()
| project arg_max_A, arg_max_B;
let PickMinA = () { arg_min(A, V) };
let PickMinB = () { arg_min(B, V) };
datatable (A:long, B:long, V:long) [1, 2, 10, 2, 1, 20]
| summarize PickMinA(), PickMinB()
| project arg_min_A, arg_min_B;

-- Local bindings must keep the original selector-based aggregate names.
print '-- UDF local bindings --';
let BoundMaxA = () { let selected = arg_max(A, V); selected };
let BoundMaxB = () { let selected = arg_max(B, V); selected };
datatable (A:long, B:long, V:long) [1, 2, 10, 2, 1, 20]
| summarize BoundMaxA(), BoundMaxB()
| project arg_max_A, arg_max_B;
let BoundMinA = () { let selected = arg_min(A, V); selected };
let BoundMinB = () { let selected = arg_min(B, V); selected };
datatable (A:long, B:long, V:long) [1, 2, 10, 2, 1, 20]
| summarize BoundMinA(), BoundMinB()
| project arg_min_A, arg_min_B;

-- A UDF used within a larger expression must not expose an internal SQL alias.
print '-- UDF in expression --';
let CountV = () { count_distinct(V) };
datatable (V:long) [1, 2]
| summarize count_distinct(V) by V
| summarize Total = CountV() + sum(count_distinct_V);

print '-- distinct / count --';
datatable (N:long) [1, 1, 2] | distinct N | sort by N asc;
datatable (N:long) [1, 1, 2] | count;
datatable (N:long) [1, 1, 2] | count as Total;

print '-- range --';
range x from 1 to 5 step 1;
range x from 0 to 10 step 5;

print '-- mv-expand --';
print a = dynamic([1, 2, 3]) | mv-expand a;

print '-- union --';
union (print a = 1), (print a = 2) | sort by a asc;

print '-- join --';
datatable (K:long, L:string) [1, 'x', 2, 'y']
| join (datatable (K:long, R:string) [1, 'p', 3, 'q']) on K
| sort by K asc;

datatable (K:long, L:string) [1, 'x', 2, 'y']
| join kind=leftouter (datatable (K:long, R:string) [1, 'p']) on K
| sort by K asc;

print '-- let --';
let threshold = 15;
datatable (N:long) [10, 20] | where N > threshold;

let Numbers = datatable (N:long) [1, 2, 3];
Numbers | where N > 1 | sort by N asc;

print '-- render and as are no-ops --';
datatable (N:long) [1] | as Result | render table;

SET dialect = 'clickhouse';
