-- The KQL `leftsemi`, `rightsemi`, `leftanti` and `rightanti` joins return only the
-- columns of the side they keep, under the names these columns have in that side.
--
-- When both inputs have a column with the same name, ClickHouse may return it as
-- `alias.name`, and whether it does depends on the side of the join and on
-- `single_join_prefer_left_table`. The result of a KQL join must not depend on
-- that: an operator after the join refers to the kept columns by their own names.
-- 05841_kql_join_kinds has the same cases with the default settings.

-- Pin the non-default value before the dialect switch, because `SET` is not KQL.
SET single_join_prefer_left_table = 0;
SET enable_kusto_dialect = 1;
SET dialect = 'kusto';

print '-- leftsemi, then project --';
datatable (K:long, V:string) [1, 'a', 2, 'b']
| join kind=leftsemi (datatable (K:long, V:string) [2, 'p', 3, 'q']) on K
| project K, V
| sort by K asc;

print '-- rightsemi, then project --';
datatable (K:long, V:string) [1, 'a', 2, 'b']
| join kind=rightsemi (datatable (K:long, V:string) [2, 'p', 3, 'q']) on K
| project K, V
| sort by K asc;

print '-- leftanti, then project --';
datatable (K:long, V:string) [1, 'a', 2, 'b']
| join kind=leftanti (datatable (K:long, V:string) [2, 'p', 3, 'q']) on K
| project K, V
| sort by K asc;

print '-- rightanti, then project --';
datatable (K:long, V:string) [1, 'a', 2, 'b']
| join kind=rightanti (datatable (K:long, V:string) [2, 'p', 3, 'q']) on K
| project K, V
| sort by K asc;

print '-- leftanti, then where on a column that is not a key --';
datatable (K:long, V:string) [1, 'a', 2, 'b', 5, 'e']
| join kind=leftanti (datatable (K:long, V:string) [2, 'p', 3, 'q']) on K
| where V != 'a'
| sort by K asc;

print '-- rightsemi without a projection returns the two right columns --';
datatable (K:long, V:string) [1, 'a', 2, 'b', 3, 'c']
| join kind=rightsemi (datatable (K:long, V:string) [4, 'r', 3, 'q', 2, 'p']) on K
| sort by K asc;

print '-- two keys, one of them named differently, and a shared column that is not a key --';
datatable (A:long, B:long, V:string) [1, 10, 'a', 2, 20, 'b', 3, 30, 'c']
| join kind=rightsemi (datatable (A:long, C:long, V:string) [1, 10, 'p', 2, 21, 'q', 3, 30, 'r']) on A, $left.B == $right.C
| project A, C, V
| sort by A asc;

print '-- the same key twice on the dropped side --';
datatable (A:long, B:long, V:string) [1, 1, 'a', 2, 3, 'b']
| join kind=leftsemi (datatable (A:long, V:string) [1, 'p', 2, 'q']) on $left.A == $right.A, $left.B == $right.A
| project A, B, V;

print '-- rightsemi after a where on the left input --';
datatable (K:long, V:string) [1, 'a', 2, 'b', 3, 'c']
| where V != 'b'
| join kind=rightsemi (datatable (K:long, V:string) [2, 'p', 3, 'q', 4, 'r']) on K
| project K, V;

print '-- rightanti after sort and take on the left input --';
datatable (K:long, V:string) [1, 'a', 2, 'b', 3, 'c']
| sort by K desc
| take 2
| join kind=rightanti (datatable (K:long, V:string) [1, 'o', 2, 'p', 3, 'q']) on K
| project K, V;

print '-- leftsemi, then rightanti --';
datatable (K:long, V:string) [1, 'a', 2, 'b']
| join kind=leftsemi (datatable (K:long, V:string) [2, 'p', 3, 'q']) on K
| join kind=rightanti (datatable (K:long, V:string) [2, 'x', 5, 'y']) on K
| project K, V;

print '-- a semi join inside the right input of an anti join --';
datatable (K:long, V:string) [1, 'a', 2, 'b', 3, 'c']
| join kind=leftanti (datatable (K:long, V:string) [1, 'o', 2, 'p'] | join kind=rightsemi (datatable (K:long, V:string) [2, 'x', 4, 'z']) on K) on K
| project K, V
| sort by K asc;

-- The side that the join drops is read only for its join keys, which get generated
-- names. A key column that already has such a name must stay that column.

print '-- a key of the dropped left side has the name of a generated key --';
datatable (K:long, __kql_join_key_1:long) [1, 2]
| join kind=rightsemi (datatable (A:long, B:long, V:string) [1, 2, 'x', 1, 1, 'y']) on $left.K == $right.A, $left.__kql_join_key_1 == $right.B
| project A, B, V;

print '-- a key of the dropped right side has the name of a generated key --';
datatable (A:long, B:long, V:string) [1, 2, 'x', 1, 1, 'y']
| join kind=leftanti (datatable (K:long, __kql_join_key_1:long) [1, 2]) on $left.A == $right.K, $left.B == $right.__kql_join_key_1
| project A, B, V;

print '-- a where on such a column before the join --';
datatable (K:long, __kql_join_key_1:long) [1, 2, 3, 0]
| where __kql_join_key_1 > 1
| join kind=rightsemi (datatable (K:long, V:string) [1, 'x', 3, 'y']) on K
| project K, V;

-- The inputs of the join are subqueries with generated aliases, `kql_left_N` and
-- `kql_right_N`. A column with such a name is an ordinary column of its input.

print '-- a kept left column has the name of the alias of the left input --';
datatable (K:long) [1, 2]
| extend kql_left_1 = tuple(11, 22)
| join kind=leftsemi (datatable (R:long) [2]) on $left.K == $right.R
| project K, kql_left_1;

print '-- a kept right column has the name of the alias of the right input --';
datatable (L:long) [2]
| join kind=rightanti (datatable (K:long) [1, 2] | extend kql_right_1 = tuple(11, 22)) on $left.L == $right.K
| project K, kql_right_1;

print '-- such a column without a projection after the join --';
datatable (K:long) [1]
| extend kql_left_1 = tuple(11, 22)
| join kind=leftanti (datatable (R:long) [5]) on $left.K == $right.R;

print '-- a dropped column has the name of the alias of its input --';
datatable (K:long) [1, 2]
| join kind=leftsemi (datatable (R:long) [2] | extend kql_right_1 = tuple(11, 22)) on $left.K == $right.R
| project K;
-- Temporary line to make the flaky check run this test.
