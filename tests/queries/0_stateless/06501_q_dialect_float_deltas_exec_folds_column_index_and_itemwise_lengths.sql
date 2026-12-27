-- The `q` dialect: the float null of `deltas`, folds over a list of numbers of different types made by `exec`, indexing
-- a column of a q-sql template by row, the lengths of the lists of an item-by-item aggregate, and a q comment before
-- a plain SQL `SET`.

SET enable_q_dialect = 1;
SET dialect = 'q';

null deltas 0w 0w;
select v:null deltas x from ([] x:0w 0w);
deltas 1 4 9;
deltas 1.5 4 9;

v:exec (sum x;avg x) from ([] x:1 2); f:{x+y}; f/[0;v];
v:exec (sum x;avg x) from ([] x:1 2); f:{x+y}; f\[0;v];
v:exec (sum x;max x) from ([] x:1 2); f:{x+y}; f/[0;v];

exec s[0] from ([] s:(1 2 3;4 5 6));
exec sum s[0] from ([] s:(1 2 3;4 5 6));
exec s[1 0] from ([] s:(1 2 3;4 5 6));
exec x[1] from ([] x:10 20 30);
exec s[1] from ([] s:("abc";"de"));
exec {x[0]} each s from ([] s:(1 2 3;4 5 6));
select y:x[i] from ([] x:10 20 30; i:2 0 1);

sum (1 2;3 4);
min (1 4;2 3);
sum (1 2;3 4 5); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
sum (1 2 3;4 5); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
avg (1 2;3 4 5); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

/ a comment of q before a SQL query
SET max_threads = 1;
1;
