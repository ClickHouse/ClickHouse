-- More of the semantics of the `q` dialect: `ij` with the repeated keys of the left table, the nulls of an index out of
-- the bounds of a list and of a key not in a dictionary, the nulls in `in` and `within`, a list in a select phrase,
-- and a stable grade.

SET max_threads = 1;
SET enable_q_dialect = 1;
SET dialect = 'q';

/ `ij` keeps every matching row of the left table, also when its key repeats.
([] k:1 1; x:10 20) ij ([k:enlist 1] y:enlist 30);
([] k:1 1 2 3; x:10 20 30 40) ij ([k:1 3] y:50 60);
ijf[([] k:1 1; x:10 20); ([k:enlist 1] y:enlist 30)];

/ An index out of the bounds of a list, a negative one included, and a key not in a dictionary give a null (an empty symbol for symbols).
a:10 20 30; a[-2];
a:10 20 30; a[3];
a:10 20 30; a[1];
a:10 20 30; a[0 3 -1 2];
s:`x`y; s[2];
d:`a`b!10 20; d`c;
d:`a`b!10 20; d`b;
d:`a`b!10 20; d[`a`c];

/ A null is in a null and in a list with a null, and in a range that starts with a null.
0N in 0N;
0N in 0N 1;
0N in 1 2;
1 in 0N;
0N within (0N;1);
0N within (1;2);
select from ([] x:0N 1) where x in 0N;
select x, w:x within (0N;1) from ([] x:0N 1 2);
lo:0N; hi:1; select x, w:x within (lo;hi) from ([] x:0N 1 2);

/ A list in a select phrase is the column of the result.
select y:10 20 from ([] x:1 2);
select y:10 20, z:5 from ([] x:1 2);

/ The equal items keep their order in a grade.
iasc 2 0N 1 0N 1;
idesc 2 0N 1 2 0N;
