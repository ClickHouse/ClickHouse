-- More of the semantics of the `q` dialect: the nulls of the statistical aggregates, folds whose step mixes floats
-- and integers, the types of the negation and of the moving windows of booleans, the order of the items of a list
-- in `exec`, the differences of datetimes, and the weighted sum of nulls.

SET enable_q_dialect = 1;
SET dialect = 'q';

/ The correlation of a constant series and the variance of nothing are the null of a float.
null 1 1 1 cor 1 3 9;
select c:null x cor y from ([] x:1 1 1;y:1 3 9);
null var 0#1f;
null dev 0#1f;
var 1 2 3 4;

/ A conditional of a float and an integer is a float, so an integer seed does not truncate the steps.
f:{$[x>0;x*0.5;x+y]}; f/[1;2 2];
f:{$[x>0;x*0.5;x+y]}; f\[1;2 2];
{x+y}/[0;1 2 3];

/ The negation and the moving sums of booleans are numbers, and so `and` takes their minimum.
a:neg 1b; a and a;
a:2 msum 11b; a and a;
a:2 mavg 01b; a and a;

/ The items of a list in `exec` are evaluated from the last to the first, and the where phrase once.
a:0; exec (a;a:1) from ([] x:1 2);
a:0; r:exec (x;x) from ([] x:1 2) where x>(a:a+1); a;
exec (x;i) from ([] x:1 2 3) where x>1;

/ The differences of datetimes are floats, the counts of days.
deltas 2000.01.01T00:00:00.000 2000.01.02T00:00:00.000;
`float$deltas 2000.01.01T00:00:00.000 2000.01.02T00:00:00.000;

/ The weighted sum of nothing but nulls is zero.
0N 0N wsum 1 2;
1 2 wsum 3 4;
