-- The `q` dialect: the values of a dictionary and the results of the aggregates keep their exact q types,
-- so Match (`~`) does not report equality between different q types.

SET enable_q_dialect = 1;
SET dialect = 'q';

/ A value of a dictionary has the q type of the values.
d:1 2!1 2h; (d 1)~1;
d:1 2!1 2h; (d 1)~1h;
d:1 2!1 2h; (d 3)~0Nh;

/ The aggregates that give a float, a long, or a boolean.
(avg 1 3)~2;
(avg 1 3)~2f;
(med 1 3)~2;
(med 1 3)~2f;
(dev 1 1)~0f;
(count 1 2)~2;
(all 1 2)~1b;

/ The sum of shorts is an int, the sum of longs is a long.
(sum 1 2h)~3;
(sum 1 2h)~3i;
(sum 1 2)~3;

/ A column has no exact q type, so the values taken from a table match by their values.
(exec avg x from ([] x:1 3))~2f;
(exec sum x from ([] x:1 3))~4;
