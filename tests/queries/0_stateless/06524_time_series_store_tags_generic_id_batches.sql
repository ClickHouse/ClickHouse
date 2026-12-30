-- timeSeriesStoreTags(id, tags) keeps the mapping id -> tags in the query context and timeSeriesIdToTags(id) /
-- timeSeriesIdToGroup(id) read it back. For an identifier type the collector has no typed map for (here plain
-- String) the mapping goes into the generic map, which handles one block at a time: it first looks up the
-- identifiers of the block that are already stored and then inserts the ones that are left.
-- Expected behaviour: the FunctionDocumentation block of src/Functions/TimeSeries/timeSeriesStoreTags.cpp --
-- "Identifier of a time series. Can be of any comparable type. Rows with NULL identifiers are skipped" and
-- "Returns the identifier of a time series (i.e. just the first argument)" -- plus the comment "Group #0 is
-- reserved for an empty set of tags" in src/Interpreters/ContextTimeSeriesTagsCollector.cpp: group numbers are
-- handed out in the order in which tag sets are stored, so they show which rows were stored and which were not.

-- Four blocks of two rows exercise the four shapes a block can have:
--   rows 0,1: two new identifiers               -> both stored, 'a' gets group 1 and 'b' gets group 2
--   rows 2,3: a known identifier and a new one  -> 'a' is found and keeps group 1, 'c' gets group 3
--   rows 4,5: a NULL identifier and a new one   -> the NULL row stores nothing, 'd' gets group 4
--   rows 6,7: a NULL identifier and a known one -> the whole block is already known, nothing is stored
-- Rows 4 and 6 carry the tag set {'__name__':'z'}. It never becomes a group, which is exactly why 'd' is
-- group 4 and not group 5. The identifiers come from `number` so that they are real columns, not constants.
-- The NULL rows have no identifier to read the mapping back with, so they read 'a' instead.

SELECT number,
       sid,
       timeSeriesIdToGroup(ifNull(sid, 'a')) AS group_of_sid_or_a,
       timeSeriesIdToTags(ifNull(sid, 'a')) AS tags_of_sid_or_a
FROM
(
    SELECT number,
           ['a', 'b', 'a', 'c', 'z', 'd', 'z', 'a'][number + 1] AS nm,
           timeSeriesStoreTags(if(number IN (4, 6), NULL, nm), map('__name__', nm)) AS sid
    FROM numbers(8)
)
ORDER BY number
SETTINGS max_block_size = 2, max_threads = 1;

-- Two rows of one and the same block giving one identifier two different tag sets: neither row is found by the
-- lookup over the stored identifiers, so the conflict shows up only while the second row is being inserted.
SELECT timeSeriesStoreTags(id, map('__name__', v))
FROM values('id String, v String', ('z', '1'), ('z', '2'))
SETTINGS max_block_size = 2, max_threads = 1
FORMAT Null; -- { serverError BAD_ARGUMENTS }
