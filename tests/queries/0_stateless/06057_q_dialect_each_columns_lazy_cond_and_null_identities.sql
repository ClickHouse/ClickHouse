-- More of the semantics of the `q` dialect: each-left and each-right take the other column as a whole, a conditional
-- evaluates only the selected branch, the null of a symbol is an empty string in lookups, shifts, and joins, drop with
-- a computed negative count, `bin` with nulls, the identities of `min` and `max`, a fold with an aggregate seed, and
-- `meta` of months and minutes.

SET max_threads = 1;
SET enable_q_dialect = 1;
SET dialect = 'q';

/ Each-left and each-right of two columns: the other column is taken as a whole.
select z:x +\: y from ([] x:1 2; y:10 20);
select z:x +/: y from ([] x:1 2; y:10 20);
update z:x *\: y from ([] x:1 2 3; y:10 20 30);

/ A conditional evaluates only the selected branch.
a:0; b:$[0b;a:1;a:2]; a;
a:0; b:$[1b;a:1;a:2]; (a;b);
$[0b;1;0b;2;3];
select z:$[x>1;x;0-x] from ([] x:1 2 3);
a:0; f:{$[x>1;a:1;a:2]}; select z:f x from ([] x:1 2); -- { serverError NOT_IMPLEMENTED }
$[1b;2]; -- { serverError NOT_IMPLEMENTED }
$[1b;2;0b;3]; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

/ The null of a symbol is an empty string: of an index out of the bounds, a key not in a dictionary, first of nothing,
/ a shift, and a row of a join without a match.
a:0#`a; a[0]=`;
d:`a`b!`x`y; (d`c)=`;
(first 0#`a)=`;
(last 0#`a)=`;
prev `a`b`c;
next `a`b`c;
2 xprev `a`b`c;
select p:prev s, n:next s, e:(prev s)=` from ([] s:`a`b`c);
t:([] k:`a`b`c; v:1 2 3); s:([k:`a`b] w:`x`y); select k, w, e:w=` from t lj s;

/ Drop with a count that is computed.
n:0-1; n _ 1 2 3;
n:0-1; n _ "abc";
n:0-5; n _ 1 2 3;
n:1; n _ 1 2 3;
n:1; n _ "abc";

/ A null is less than every other value in `bin`.
0N 1 bin 1;
0N 1 bin 0N;
0N 0N 1 3 bin 2;
1 2 3 bin 0;

/ The minimum and the maximum of nothing but nulls are the infinities, and so are the running ones of the initial nulls.
min 0n 0n;
max 0n 0n;
min 0N 0N;
max 0N 0N;
mins 0n 5;
maxs 0n 5;
mins 0n 5 0n 1;
select lo:min x, hi:max x from ([] x:0n 0n);
select lo:mins x, hi:maxs x from ([] x:0n 2 0n 1);
min 0n 1 0n;

/ A fold and a scan with an aggregate seed, combined with a column.
select x, y:{x+y}/[sum x;1 2] from ([] x:1 2);
select x, y:{x+y}\[sum x;1 2] from ([] x:1 2);

/ The months and the minutes of a table made in the program.
meta ([] m:enlist 2003.07m; u:enlist 01:02; d:enlist 2003.07.01; v:enlist 01:02:03);
