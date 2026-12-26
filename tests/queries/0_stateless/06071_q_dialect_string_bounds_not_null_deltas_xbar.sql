-- More of the semantics of the `q` dialect: an index out of the bounds of a string, nested lists of strings and each
-- that returns strings keep the strings, `not` of a null is false, `deltas` of timestamps are timespans, `xbar` of
-- lists and nullable columns of times, and an aggregate combined with a list in a column.

SET max_threads = 1;
SET enable_q_dialect = 1;
SET dialect = 'q';

/ An index out of the bounds of a string, a negative one included, gives an empty string.
s:"abc"; s[-2];
s:"abc"; s[3];
s:"abc"; s[-2]~s[3];
s:"abc"; s[0 2 5];

/ Strings stay strings in nested lists and in the result of each.
a:(("abc";"de");("f";"gh")); b:a[0]; count b[0];
a:{x} each ("abc";"de"); count each a;

/ The negation of a null is false.
not 0N;
not 0N 0 1;
~0N;
select from ([] x:0N 0 1) where not not x;

/ The differences of timestamps are timespans.
`long$deltas 2000.01.01D00:00:00 2000.01.01D00:00:00.000000001;
select y:`long$deltas x from ([] x:2000.01.01D00:00:00 2000.01.01D00:00:00.000000001);

/ `xbar` of a list of times and of a nullable column of times.
1000 xbar 10:30:00.001 10:31:00.999;
select y:1000 xbar x from ([] x:10:30:00.001 0Nt);

/ An aggregate combined with a list is a column alongside the other columns.
select x,y:sum 1 2+sum x from ([] x:1 2);
update y:sum 1 2+sum x from ([] x:1 2);
