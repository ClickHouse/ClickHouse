-- More of the semantics of the `q` dialect: the exact q types of joined and taken lists, the nulls of the arithmetic
-- of floats, `in` of an aggregate list, the uniform functions of a filtered `update`, the negation of a boolean, the
-- casts to chars, `count` of a list of lists, and the folds of the division.

SET enable_q_dialect = 1;
SET dialect = 'q';

/ The join and the take of shorts keep their exact type, so they do not match longs.
(1h,2h)~1 2;
(1h,2h)~1 2h;
a:2#1h; a~1 1;
a:2#1h; a~1 1h;

/ The arithmetic of floats that makes a NaN makes the null.
null 0w-0w;
null 0w*0;
null -1 xexp 0.5;
2 xexp 3;
sum (0w-0w),1 2f;

/ An aggregate list on the right of `in` is given to every row.
select x,y:x in (sum x;2*sum x) from ([] x:1 2 3);

/ A uniform function of a filtered update is computed only for the selected rows.
update y:sum sums 1 div x from ([] x:0 1) where x>0;
update y:sums 1 div x from ([] x:0 1 2) where x>0;
delete from ([] x:0 1) where x>0,(sum sums 1 div x)>0;

/ The unary minus of a boolean is an int, as `neg`.
a:- 1b; a and a;

/ A cast of a number to a char takes its code.
`char$42;
("c"$65)~"A";
"c"$72 105;

/ The count of a list of lists is an atom.
count count (1 2;3 4);
2#count (1 2;3 4);

/ The folds and the scans of the division.
%/[1f;2 2];
%\[1f;2 2];
+/[1f;2 3];
