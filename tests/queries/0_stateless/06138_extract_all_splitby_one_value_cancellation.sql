-- The tokens of one value are produced inside a single call of `extractAll`, `splitBy*` and the other functions of
-- the same driver, which checks the deadline between tokens. 200000 tokens are more than the 65536 units between
-- two checks.
--
-- Every argument is a constant, so each call runs while the query is analysed. There, with
-- `timeout_overflow_mode = 'break'`, a deadline that has already passed is reported only by the call itself; a
-- pipeline would turn it into a cancelled query that reports nothing.

SELECT length(extractAll(repeat('a', 200000), 'a'))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

SELECT length(splitByRegexp('[,]', repeat(',', 200000)))
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

-- `arrayMap` passes its lambda a full column (checked by the first query below), so this call takes the path for a
-- value that is not a constant.
SELECT arrayMap(x -> dumpColumnStructure(x), [repeat('a', 3)]);

SELECT length(arrayMap(x -> extractAll(x, 'a'), [repeat('a', 200000)])[1])
SETTINGS max_execution_time = 0.00001, timeout_overflow_mode = 'break'; -- { serverError TIMEOUT_EXCEEDED }

SELECT
    length(extractAll(repeat('a', 200000), 'a')),
    length(splitByRegexp('[,]', repeat(',', 200000))),
    length(arrayMap(x -> extractAll(x, 'a'), [repeat('a', 200000)])[1]),
    length(extractAll(materialize(repeat('a', 200000)), 'a'));
