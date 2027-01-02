-- The `q` dialect: the columns of a table literal are evaluated from the last one to the first one, `wavg` of nothing
-- but null products, moving sums over a column of nulls, list functions of strings, dictionaries of unequal counts,
-- aggregates and uniform functions of an indexed column, and a seeded fold over the general empty list.

SET enable_q_dialect = 1;
SET dialect = 'q';

a:0; ([] x:enlist a; y:enlist (a:1));
a:0; flip `x`y!(enlist a;enlist (a:1));
a:0; ([k:enlist a] y:enlist (a:1));

0w 0w wavg 0 0f;
(sum (0w 0w)*0 0f)%sum 0w 0w;
select v:w wavg x from ([] w:0w 0w; x:0 0f);
null 1 2 wavg 0N 0N;

select y:2 msum x from ([] x:0N 0N 1);
2 msum 0N 0N 1;
select y:2 msum x by g from ([] g:1 1 2 2; x:0N 0N 0N 3);

distinct "abac";
asc "cba";
desc "bca";
iasc "bac";
idesc "bac";
|"abc";
exec distinct each s from ([] s:("abac";"bbc"));
exec iasc each s from ([] s:("ba";"abc"));
distinct "";

d:1 2!enlist 10; d 2; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
d:1 2!enlist 10; count d; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
1 2!enlist 10; -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
d:1 2!til 1; d 2; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
d:1 2!til 2; d 2;
d:`a`b!1; d`b;

select y:sum x[i] from ([] x:10 20 30; i:2 0 1);
select y:sums x[i] from ([] x:10 20 30; i:2 0 1);
select y:x[i] from ([] x:10 20 30; i:2 0 1);
select y:(sum x;2*sum x)[i mod 2] from ([] x:10 20 30; i:2 0 1);

f:{x+y}; f/[42;()];
f:{x+y}; f/[42;0#1];
f:{x+y}; count f\[42;()];
