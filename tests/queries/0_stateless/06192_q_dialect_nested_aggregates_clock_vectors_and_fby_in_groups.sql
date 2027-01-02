-- The `q` dialect: exact q types of dictionary counts and temporal accessors, float nulls of `wsum`, `sum`, and `prd`,
-- folds over general lists of numbers, shifts of lists of symbol lists, `fby` within the groups of the by phrase,
-- aggregates of lists of lists item by item, real and clock vector literals, and `xbar` of times in nanoseconds.

SET enable_q_dialect = 1;
SET dialect = 'q';

/ A count of a dictionary is a long, an accessor gives its own q type.
(count `a`b!1 2)~2h;
(count `a`b!1 2)~2;
(`year$2024.01.01)~2024h;
(`year$2024.01.01)~2024i;

/ A NaN from infinities is the q null.
0w 1f wsum 0 2f;
sum (0w 1f)*0 2f;
null sum 0w -0w;
null prd 0w 0;
sum 1 2 3;

/ A fold over a general list of numbers widens to the promoted type.
f:{x+y}; f/[0;(1;2.5)];
f:{x+y}; f\[0;(1;2.5)];

/ The missing item of a list of lists of symbols is an empty list.
prev (`a`b;`c`d);
(prev (`a`b;`c`d))~(();`a`b);
next (`a`b;`c`d);
prev ("ab";"cd");

/ `fby` within the groups of the by phrase.
update y:(sum;x) fby h by g from ([] g:`a`b;h:1 1;x:10 20);
select y:(sum;x) fby h by g from ([] g:`a`b;h:1 1;x:10 20);
update y:(sum;x) fby h from ([] g:`a`b;h:1 1;x:10 20);

/ Aggregates of lists of lists, item by item.
min (1 4;2 3);
max (1 4;2 3);
sum (1 2;3 4);
prd (1 2;3 4);
avg (1 2;3 4);
sum (1 0N;3 4);

/ Real and clock vector literals.
1.5 2.5e;
12:34 01:02:03;
01:02:03 12:34 11:59:59.999u;

/ `xbar` of times of day is exact to a nanosecond.
`long$1 xbar 0D00:00:00.000000009;
2 xbar 10:03;
0D00:15:00 xbar 0D10:37:12;
5 xbar 10:37:12;
100 xbar 10:37:12.345;
0D00:00:01 xbar 10:37:12.345;
