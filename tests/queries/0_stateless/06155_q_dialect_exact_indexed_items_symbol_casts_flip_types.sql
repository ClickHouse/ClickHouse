-- More of the semantics of the `q` dialect: an item of a list of literals and a symbol cast keep the exact q type for
-- Match (`~`), and a table made by `flip` keeps the q types of its columns (strings and months).

SET max_threads = 1;
SET enable_q_dialect = 1;
SET dialect = 'q';

((1 2h)[0])~1;
((1 2h)[0])~1h;
((1 2)[1])~2;
(`$"abc")~"abc";
(`$"abc")~`abc;
(`symbol$"abc")~"abc";

t:flip (enlist `s)!enlist ("abc";"de"); exec count each s from t;
t:flip (enlist `m)!enlist 2003.07m 2003.08m; select n:`long$m from t;
t:flip `a`b!(("abc";"de");("f";"ghij")); exec count each b from t;
t:flip `a`b!(1 2;3 4); select from t;
