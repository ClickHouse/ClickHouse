-- More of the semantics of the `q` dialect: `uj` and `,` of keyed tables are an upsert, `ljf`, `ijf`, and `ujf` do not
-- replace a value with a null, and the scans, `first`, `last`, and `all` of empty inputs do not invent values.

SET max_threads = 1;
SET enable_q_dialect = 1;
SET dialect = 'q';

/ The records of the right table update the ones of the left table with the same keys, and the others are added.
([k:1 2] x:10 20) uj ([k:2 3] x:200 300);
([k:1 2] x:10 20) , ([k:2 3] x:200 300);
/ The columns that only the left table has keep their values.
([k:1 2] x:10 20; y:`a`b) uj ([k:2 3] x:200 300; z:5 6);
/ The tables without keys are concatenated.
([] k:1 2; x:10 20) uj ([] k:2 3; x:200 300);
/ The keyed tables with different keys do not make an upsert.
([k:1 2] x:10 20) uj ([x:10 20] k:1 2); -- { serverError TYPE_MISMATCH }

/ A null of the right table replaces the value in `lj` and `ij`, and does not in `ljf`, `ijf`, and `ujf`.
([] k:1 2; x:10 20) lj ([k:1 2] x:0N 200);
([] k:1 2; x:10 20) ljf ([k:1 2] x:0N 200);
([] k:1 2; x:10 20) ij ([k:enlist 1] x:enlist 0N);
([] k:1 2; x:10 20) ijf ([k:enlist 1] x:enlist 0N);
([k:1 2] x:10 20) ujf ([k:2 3] x:0N 300);

/ A scan without a seed has as many items as the list.
f:{x+y}; f\0#1;
count ({x+y}\0#1);
f:{x+y}; f\1 2 3;
/ An over without a seed of an empty list is an exception.
f:{x+y}; f/0#1; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
f:{x+y}; f/1 2 3;

/ `first` and `last` of nothing are a null.
first 0#1;
last 0#1;
first 1 2 3;
last 1 2 3;
select f:first x, l:last x from .ch.sql "SELECT toInt64(number) AS x FROM numbers(0)";
select f:first x, l:last x from .ch.sql "SELECT toInt64(number) AS x FROM numbers(3)";

/ `all` of nothing is true, and `any` of nothing is false.
select a:all x, b:any x from ([] x:1 2) where x>3;
select a:all x, b:any x from ([] x:1 0);
all 0#1;
any 0#1;
