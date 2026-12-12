-- More of the semantics of the `q` dialect: the null of a symbol is an empty string in `ljf`, `ijf`, `ujf`, `null`,
-- `^`, and `fills`, a null is the minimum of `mmin`, `exec` of a value that does not depend on the rows keeps its shape,
-- and `#` takes nulls from an empty list.

SET max_threads = 1;
SET enable_q_dialect = 1;
SET dialect = 'q';

([] k:enlist 1; x:enlist `a) ljf ([k:enlist 1] x:enlist `);
([] k:enlist 1; x:enlist `a) ijf ([k:enlist 1] x:enlist `);
([k:enlist 1] x:enlist `a) ujf ([k:enlist 1] x:enlist `);
([] k:enlist 1; x:enlist `a) lj ([k:enlist 1] x:enlist `);
([] k:1 2; x:`a`b) ljf ([k:1 2] x:``c);
null `a``b;
null `;
`z ^ `a``b;
fills `a``b`;
select y:fills x from ([] x:``a``b);

2 mmin 1 0N 3;
3 mmin 5 4 0N 3 2 1;
2 mmax 1 0N 0N;
select y:2 mmin x from ([] x:1 0N 3 4);

exec 1 from ([] x:10 20);
exec 10 20 from ([] x:0#1);
exec 1 from ([] x:0#1);
exec sum x from ([] x:10 20);
exec x from ([] x:10 20);

3#0#1;
-3#0#1;
3#0#`a;
5#1 2;
-5#1 2;
