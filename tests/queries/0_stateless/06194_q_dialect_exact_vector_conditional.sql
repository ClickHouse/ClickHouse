-- The `q` dialect: the vector conditional `?[c;a;b]` keeps the q type of its alternatives when they have the same one,
-- so Match (`~`) is strict about it.

SET enable_q_dialect = 1;
SET dialect = 'q';

(?[1b;1h;2h])~1;
(?[1b;1h;2h])~1h;
(?[0b;1h;2h])~2;
(?[0b;1h;2h])~2h;
(?[1b;1;2])~1;
(?[1b;1;2])~1h;
