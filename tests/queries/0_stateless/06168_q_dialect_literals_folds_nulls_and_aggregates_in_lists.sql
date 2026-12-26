-- More of the semantics of the `q` dialect: the literals of dates, timestamps, months, and narrow integers, the operator
-- after a typed null, projections of operators, duplicate modifiers of `select`, the rounding of casts, the differences
-- of datetimes, the types of the arithmetic of booleans, sums of nulls, exact products of integers, shifts of nested
-- lists, explicit returns, folds with integer seeds, symbol columns added by `update`, `in` with a column on the right,
-- `exec` of a list of columns, aggregate lists in `bin`, `sv`, and `within`, aggregates of rows that `where` excludes,
-- the float nulls of `sqrt`, `%`, and `avg`, and the order of the rows of joined tables.

SET enable_q_dialect = 1;
SET dialect = 'q';

/ A day that does not exist in its month is not a date, while a leap day is.
2024.02.29;
2023.02.29; -- { clientError SYNTAX_ERROR }

/ A number with a point after four digits is a float, not a date.
1234.56;
-1234.56;
2024.01m;

/ The first timestamp of q, whose midnight is out of the range of the timestamps.
`long$1707.09.22D00:12:43.145224194;
1707.09.22D00:12:43.145224193; -- { clientError SYNTAX_ERROR }

/ The suffix of the last item makes a month vector.
2018.05 2018.07 2019.01m;
2018.05 2018.07;

/ The range of narrow integers is checked for an atom as for the items of a list.
-1b; -- { clientError SYNTAX_ERROR }
32768h; -- { clientError SYNTAX_ERROR }
32767h;

/ The operator after a typed null is not an exponent.
null 0Ne+1;
1e+1;

/ An operator without its right operand is a projection.
(3 +) 4;
(3 -) 4;

/ Two limits or two orders of select.
select[1;2] from ([] x:1 2 3); -- { clientError SYNTAX_ERROR }
select[>x;<x] from ([] x:1 2 3); -- { clientError SYNTAX_ERROR }
select[2;>x] from ([] x:1 2 3);

/ A cast to an integer rounds an exact half away from zero.
`long$2.5 -2.5 3.5 2.4;
`int$9.5;

/ The difference of two datetimes is a float number of days.
(2000.01.02T00:00:00-2000.01.01T00:00:00)=1;
`long$(2000.01.02T00:00:00-2000.01.01T00:00:00);

/ The arithmetic and the sums of booleans are numbers.
a:1b+1b; a and a;
a:sum 11b; a and a;
a:sums 11b; a and a;

/ The sum of nothing but nulls is zero.
sum 0N 0N;
select sum x from ([] x:0N 0N);

/ The products of integers are exact.
prd 9007199254740993 1;
prds 9007199254740993 1;
select p:prds x from ([] x:9007199254740993 1);

/ The missing item of a shifted list of lists is an empty list.
count each prev (1 2;3 4);
count each next (1 2;3 4);
1 xprev (1 2;3 4);

/ An explicit return ends the function.
f:{:x;2*x}; f[5];

/ An integer seed does not truncate the floats of a fold, and a list seed is accumulated as a list.
+/[0;1.5 2.5];
+\[0;1.5 2.5];
+/[1 2;(3 4;5 6)];

/ A symbol column that update adds has empty symbols in the rows that it does not update.
t:update s:`a from ([] x:1 2) where x=1; select from t where s=`;

/ A column on the right of in is the whole list of its values.
select from ([] x:1 2; y:2 3) where x in y;
select x,y:1 in x from ([] x:1 2);

/ exec of a list of columns is a list of lists.
exec (x;y) from ([] x:1 2 3;y:4 5 6);
exec (sum x;2*sum x) from ([] x:1 2);

/ An aggregate list in bin, sv, and within.
exec (sum x;2*sum x) bin 3 from ([] x:1 2);
select x,y:(sum x;2*sum x) bin 3 from ([] x:1 2);
exec "," sv string (sum x;2*sum x) from ([] x:1 2);
w:within; exec w[3;(sum x;2*sum x)] from ([] x:1 2);

/ The aggregates of update and of the later constraints of a where phrase see only the selected rows.
update x:sum 1 div x from ([] x:0 1) where x>0;
delete from ([] x:0 1) where x>0,(sum 1 div x)>0;

/ The float null of a function out of its domain is a null.
null sqrt -1;
sum sqrt -1 4;
select from ([] x:-1 4) where null sqrt x;
null 0%0;

/ The rows of joined tables are in the order of the tables, also with several threads.
count distinct deltas exec x from ([] x:til 100000),([] x:100000+til 100000);
count distinct deltas exec x from ([] x:til 100000) uj ([] x:100000+til 100000);
