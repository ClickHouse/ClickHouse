-- More of the semantics of the `q` dialect: the items of a column of lists of strings and of a conditional of lists of
-- strings keep being strings, and an aggregate captured in the indexing of a string or in a search of a list (`?`) is
-- broadcast alongside a column and keeps its source table in `exec`.

SET max_threads = 1;
SET enable_q_dialect = 1;
SET dialect = 'q';

t:([] s:(("abc";"de");("f";"gh"))); a:exec s from t; count (a[0])[0];
t:([] s:(("abc";"de");("f";"gh"))); exec count each s from t;
t:([] s:("abc";"de")); exec count each s from t;
t:([] s:`abc`de); exec count each s from t;
count each $[1+0;("abc";"de");("f";"gh")];
count each $[0;("abc";"de");("f";"gh")];

select x,y:(string sum x) 0 from ([] x:1 2);
exec (string sum x) 0 from ([] x:1 2);
select x,y:(string sum x) x from ([] x:0 1);
select x,y:(sum x;2*sum x)?3 from ([] x:1 2);
exec (sum x;2*sum x)?3 from ([] x:1 2);
exec (sum x;2*sum x)?6 from ([] x:1 2);
select x,y:(sum x;2*sum x)?x from ([] x:3 6);
