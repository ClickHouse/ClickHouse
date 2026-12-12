-- More of the semantics of the `q` dialect: the virtual column `i` is the index in the queried table, each pairs a column
-- with a conforming list, `::` in a function assigns a global, each-prior starts from the identity of `+` and `*`,
-- `wavg` does not overflow, `min` and `max` of nothing are infinities, a cast keeps the nulls, a fold with a column seed
-- in `exec`, and the null of an absent symbol column in `uj`.

SET max_threads = 1;
SET enable_q_dialect = 1;
SET dialect = 'q';

/ The virtual column `i` is the index of the row in the table, not among the rows that the where phrase leaves.
select ix:i,x from ([] x:10 20 30) where x>10;
select from ([] x:10 20 30) where x>10,i<1;
select from ([] x:10 20 30) where x>10,i<2;
select from ([] x:10 20 30) where x>10;
exec i from ([] x:10 20 30) where x>10;
select[-1] i,x from ([] x:10 20 30) where x>10;
select n:count i by g from ([] g:`a`b`a; x:1 2 3) where x>1;

/ Each of a column and a conforming list pairs their items.
select z:{x+y}'[x;10 20] from ([] x:1 2);
select z:{x+y}'[x;10 20 30] from ([] x:1 2); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

/ `::` in a function assigns the global variable, or the local one of that name.
a:0; f:{a::x}; f[42]; a;
f:{b:1; b::x; b}; f[5];

/ Each-prior starts from the identity of `+` and `*`.
+':2 3 4;
*':2 3 4;
select y:+':x, z:*':x from ([] x:2 3 4);

/ `wavg` is calculated in floats.
10000000000 10000000000 wavg 10000000000 10000000000;
select w:weight wavg price from ([] weight:10000000000 10000000000; price:10000000000 10000000000);
1 2 3 wavg 1 0N 3;

/ `min` and `max` of nothing are their identities.
min 0#1f;
max 0#1f;
select m:min x, n:max x from ([] x:0#1f);

/ A cast keeps the nulls.
select y:`int$x from ([] x:1 0N 2);
`int$1 0N 2;
select s:sum `int$x by g from ([] g:1 1 2; x:1.4 2.6 3);

/ A fold and a scan with a column as the seed.
exec {x+y}/[x;1 2] from ([] x:1 2);
exec {x+y}\[x;1 2] from ([] x:1 2);

/ The null of an absent symbol column in `uj` of unkeyed tables is the empty symbol.
t:([] k:enlist 1; s:enlist `a) uj ([] k:enlist 2; x:enlist 10); select from t where s=`;
