-- More of the semantics of the `q` dialect: an assignment in a branch of a conditional that is not a constant and in the
-- function of an iterator is rejected, casts of numbers to the clock types keep the nulls, `distinct` and `union` keep
-- a null, `wsum` does not overflow, a string taken from a list is a string, a computed negative count of `sublist`
-- takes from the end, and `deltas` of dates.

SET max_threads = 1;
SET enable_q_dialect = 1;
SET dialect = 'q';

/ A conditional with a constant condition evaluates only the selected branch.
a:0; b:$[0b;a:1;a:2]; a;
/ Otherwise an assignment in a branch is rejected, also of the value that the variable had, and of a global variable.
a:1; old:a; b:$[1+0;a:2;a:old]; a; -- { serverError NOT_IMPLEMENTED }
a:0; f:{[x] $[x;a::1;a::2]}; r:f[1+0]; a; -- { serverError NOT_IMPLEMENTED }
/ A local variable of a function called in a branch is fine.
f:{[x] y:x+1; y*2}; $[1+0;f[1];f[2]];
/ A condition is true when it is not zero.
$[1+0;10;20];
$[0+0;10;20];
$[0+0;10;1+1;30;40];
select y:$[x;`yes;`no] from ([] x:0 2 0N);

/ The function of an iterator cannot assign a variable that the rest of the program sees.
a:0; f:{[x] a::a+1}; r:f each 0#1; a; -- { serverError NOT_IMPLEMENTED }
a:0; f:{[x] a::a+1}; r:f each 1 2 3; a; -- { serverError NOT_IMPLEMENTED }
a:0; f:{[x;y] a::a+1;x+y}; r:f/[0;0#1]; a; -- { serverError NOT_IMPLEMENTED }
f:{[x] y:x+1; y*2}; f each 1 2 3;

/ Casts of numbers to the clock types keep the nulls.
"t"$42 0N 1000;
"n"$42 0N 1000;
"u"$42 0N 1000;
"v"$42 0N 1000;
select t:"t"$x from ([] x:42 0N 1000);

/ `distinct` and `union` keep a null.
distinct 0N 1 0N;
0N 1 union 0N 2;
select y:distinct x from ([] x:0N 1 0N);
distinct `a`b`a;

/ `wsum` does not overflow.
10000000000 10000000000 wsum 10000000000 10000000000;
select s:weight wsum price from ([] weight:10000000000 10000000000; price:10000000000 10000000000);
1 2 3 wsum 1 2 3;

/ A string taken from a list is a string.
count each ("abc";"de");
count (("abc";"de")[0]);

/ A negative count of `sublist` takes from the end, also when it is computed.
n:0-2; n sublist 1 2 3 4;
n:2; n sublist 1 2 3 4;
-2 sublist 1 2 3 4;

/ `deltas` of dates are the differences of the counts of days.
deltas 2024.01.01 2024.01.02;
select d:deltas x from ([] x:2024.01.01 2024.01.05);
