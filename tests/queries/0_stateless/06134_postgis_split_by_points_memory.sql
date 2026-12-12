-- A line cut by its own points in order: every point cuts the last piece into a short one and a long one.
-- The memory of the cut pieces is used again, so the call needs memory linear in the length of the line,
-- not the sum of the lengths of all the long pieces (about 800 MB for these 10 thousand points).
SELECT length(ST_Split(
    (SELECT ST_MakeLine(groupArray(ST_Point(number, 0))) FROM numbers(10000)),
    arrayMap(i -> (toFloat64(i), 0.), range(10000))::MultiPoint))
SETTINGS max_memory_usage = 100000000;

-- The same points in reverse order: every point cuts the last piece into a long one and a short one,
-- and a short piece must not keep the memory of the long piece that it was cut from.
SELECT length(ST_Split(
    (SELECT ST_MakeLine(groupArray(ST_Point(number, 0))) FROM numbers(10000)),
    arrayMap(i -> (toFloat64(i), 0.), arrayReverse(range(10000)))::MultiPoint))
SETTINGS max_memory_usage = 100000000;
