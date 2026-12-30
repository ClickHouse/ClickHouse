-- The `q` dialect: the float nulls of moving deviations and of the products of `wavg`, the nulls in the population of
-- `med`, the greater of a null and a value regardless of `least_greatest_legacy_null_behavior`, a uniform function of
-- a uniform function over a column, and the reductions of an empty list.

SET enable_q_dialect = 1;
SET dialect = 'q';

null 2 mdev 0w 0w;
select v:null 2 mdev x from ([] x:0w 0w);
0w 1f wavg 0 2f;
(sum (0w 1f)*0 2f)%sum 0w 1f;

med 1 2 0N 4;
select med x from ([] x:1 2 0N 4);
med 1 2 3;
med 3 1 4 2;
null med 0N 0N 1;
null med 0#1f;
select m:med x by g from ([] g:1 1 1 2 2; x:1 0N 3 5 6);
select from ([] g:1 1 1 2 2; x:1 0N 3 5 6) where x>(med;x) fby g;

select y:sums sums x from ([] x:1 2 3);
select y:sums prev x from ([] x:1 2 3);
select y:sums sums sums x from ([] x:1 2 3);
update y:sums sums x by g from ([] g:1 1 2 2; x:1 2 3 4);
update y:sums sums x from ([] x:1 2 3 4; c:1011b) where c;

sum ();
sum 0x;
prd ();
null avg ();
sum 0#1;
0x,0x01;

SET dialect = 'clickhouse';
SET least_greatest_legacy_null_behavior = 1;
SET dialect = 'q';

2|0N;
0N or 2;
null 0N|0N;
select y:x|1 from ([] x:0N 2);
1 0N 3|0N 2 0N;
