-- The `q` dialect: the results of the iterators (each, over, scan) keep the exact q types of the results of their functions,
-- and the builtins whose results have a q type of their own (`til`, `ratios`, `like`, ...) give it exactly,
-- so Match (`~`) does not report equality between different q types.

SET enable_q_dialect = 1;
SET dialect = 'q';

/ Each.
({x+1} each 1 2)~2 3h;
({x+1} each 1 2)~2 3;
({x+1h} each 1 2h)~2 3i;

/ Over and scan.
f:{x+y}; (f/[0;1 2])~3h;
f:{x+y}; (f/[0;1 2])~3;
f:{x+y}; (f\[0;1 2])~1 3h;
f:{x+y}; (f\[0;1 2])~1 3;

/ The builtins with a q type of their own.
(first ratios 1 2)~1;
(first ratios 1 2)~1f;
(first til 2)~0h;
(first til 2)~0;
(til 2)~0 1;
(1 2 3 bin 2)~1h;
(1 2 3 bin 2)~1;
(2 4 within 1 3)~10b;
(2 4 within 1 3)~1 0;
(1~1)~1b;
(1~1)~1;
(wavg[1 1;3 3])~3;
(wavg[1 1;3 3])~3f;
(reciprocal 2)~0.5;
(reciprocal 2)~0.5e;
(where 101b)~0 2;
(where 101b)~0 2h;
