-- The `q` dialect: `month` and `week` of dates before 1970, strings selected by `?[c;a;b]`, symbols kept by `upper` and
-- `lower`, nulls in the item-by-item aggregates of lists of lists, `xbar` of a timestamp by a timespan in nanoseconds,
-- float nulls of running and moving sums and products, and `fby` by a uniform function.

SET enable_q_dialect = 1;
SET dialect = 'q';

`month$1960.01.15;
`week$1960.01.15;
`month$2020.03.15;
`week$2024.12.18;
select m:`month$d, w:d.week from ([] d:1960.01.15 2024.12.18);

count ?[1b;"abc";"def"];
first ?[1b;"abc";"def"];
count each ?[1b;("abc";"de");("foo";"gh")];

count upper `abc;
count lower `ABC;
count each upper `ab`cde;
count upper "abc";

sum (1 0N;3 4);
prd (1 0N;3 4);
min (1 0N;3 4);
max (1 0N;3 4);
avg (1 0N;3 4);
sum (1 2;3 4);

`long$(0D00:00:00.000000015 xbar 2000.01.01D00:00:00.000000030);
0D00:15:00 xbar 2000.01.01D10:37:12;

null sums 0w -0w;
null 2 msum 0w -0w;
null prds 0w 0;
sums 1 2 3f;
select s:null sums x, m:null 2 msum x, p:null prds x from ([] x:0w -0w 1);

select y:(sum;x) fby sums h from ([] h:1 0 1;x:10 20 100);
update y:(sum;x) fby sums h from ([] h:1 0 1;x:10 20 100);
