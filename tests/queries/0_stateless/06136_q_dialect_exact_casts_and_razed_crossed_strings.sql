-- More of the semantics of the `q` dialect: a cast, and the first, last, minimum and maximum of a list of literals keep
-- the exact q type for Match (`~`), and the strings of a razed column and of crossed lists keep being strings.

SET max_threads = 1;
SET enable_q_dialect = 1;
SET dialect = 'q';

(`short$1)~1;
(`short$1)~1h;
(`short$1)=1;
(`long$1h)~1;
("H"$"1")~1;
("H"$"1")~1h;
(first 1 2h)~1;
(first 1 2h)~1h;
(last 1 2h)~2h;
(min 1 2h)~1;
(max 1 2h)~2h;
(first 1 2)~1;
(first 1 2)~1h;
a:("abc";"de") cross ("f";"gh"); count each a[0];
count ("abc";"de") cross ("f";"gh");
exec count each raze s from ([] s:(("abc";"de");("f";"gh")));
