-- KQL arg_max and arg_min argument order and aggregate alias regression coverage.

SET enable_kusto_dialect = 1;
SET prefer_column_name_to_alias = 0;
SET dialect = 'kusto';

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

SET dialect = 'clickhouse';
