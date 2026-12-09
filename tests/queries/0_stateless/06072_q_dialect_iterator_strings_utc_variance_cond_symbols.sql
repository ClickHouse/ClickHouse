-- More of the semantics of the `q` dialect: over and scan keep the strings that their function returns, the timestamps
-- are in UTC whatever the time zone of the session is, the variance of an atom is zero, a conditional keeps the q type
-- of its branches, the symbols of a table are atoms, and a lookup of a dictionary or a list of aggregates is an aggregate.

SET max_threads = 1;
SET session_timezone = 'Europe/Berlin';
SET enable_q_dialect = 1;
SET dialect = 'q';

count {y}/[("abc";"de")];
count each {y}\[("abc";"de")];

2024.03.31D03:30:00-2024.03.31D01:30:00;
`long$2024.07.01D00:00:00;
2024.07.01D10:00:00;
"p"$2024.07.01;
"P"$"2024.07.01D10:00:00";

var 2;
dev 2;
var enlist 2;
dev enlist 2;
svar 1 2 3;

m:$[1+0;2024.01m;2024.02m]; m+1;
m:$[1+0;01:00;02:00]; m+1;
count $[1+0;"abc";"de"];

count each `abc`de;
exec count each s from ([] s:`abc`de);
t:([] s:`abc`de); count each t`s;
exec count each s from ([] s:("abc";"de"));
meta ([] s:("abc";"de"); y:`a`b);

select x,y:(1 2!(sum x;sum x)) 1 from ([] x:1 2);
exec (1 2!(sum x;sum x)) 1 from ([] x:1 2);
select x, y:(sum x; 2*sum x) 1 from ([] x:1 2);
