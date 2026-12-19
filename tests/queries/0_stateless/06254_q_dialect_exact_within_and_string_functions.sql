-- The `q` dialect: `within` gives booleans, `ssr`, `sv`, and `vs` give strings (or symbols for a symbol separator),
-- and an item of a string is a character, so Match (`~`) is strict about their q types.

SET enable_q_dialect = 1;
SET dialect = 'q';

(2 within (1;3))~1;
(2 within (1;3))~1b;
(5 within (1;3))~0b;
(ssr["abc";"b";"x"])~`axc;
(ssr["abc";"b";"x"])~"axc";
("," sv ("a";"b"))~`$"a,b";
("," sv ("a";"b"))~"a,b";
("," vs "a,b")~`a`b;
("," vs "a,b")~("a";"b");
("abc"[1])~"b";
("abc"[1])~`b;
