-- More of the semantics of the `q` dialect: the items of joined lists of strings and of the list of a column of strings
-- keep being strings, while a grade (`iasc`, `idesc`) of a list of strings is a list of indices.

SET max_threads = 1;
SET enable_q_dialect = 1;
SET dialect = 'q';

a:("abc";"de"),("f";"gh"); count each a;
count each ("abc";"de"),enlist "xyz";
count each `a`bb,`ccc;
count each 1 2,3;
exec count each distinct s from ([] s:("abc";"de";"abc"));
exec count each asc s from ([] s:("de";"abc"));
exec count each s except enlist "de" from ([] s:("de";"abc"));
exec count each distinct s from ([] s:`abc`de);
iasc ("de";"abc");
count each idesc ("de";"abc");
exec count each iasc s from ([] s:("de";"abc"));
