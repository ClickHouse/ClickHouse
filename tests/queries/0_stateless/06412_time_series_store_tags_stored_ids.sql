-- Tests for timeSeriesStoreTags with identifiers which are stored already.

SELECT 'UInt64 identifier: the same tags in other forms in one block are one set of tags:';
SELECT groupArray(toString(timeSeriesIdToTags(timeSeriesStoreTags(1::UInt64, t))))
FROM (SELECT arrayJoin([[('b', '2'), ('a', '1')], [('a', '1'), ('b', '2'), ('a', '1')], [('a', '1'), ('c', ''), ('b', '2')]]) AS t)
SETTINGS max_block_size = 1000;

SELECT 'UInt64 identifier: other tags for a new identifier in the same block:';
SELECT sum(timeSeriesStoreTags(1::UInt64, t))
FROM (SELECT arrayJoin([[('a', '1')], [('a', '2')]]) AS t)
SETTINGS max_block_size = 1000; -- { serverError BAD_ARGUMENTS }

SELECT 'UInt64 identifier: a stored identifier with the same tags as a map:';
SELECT timeSeriesIdToTags(timeSeriesStoreTags(timeSeriesStoreTags(1::UInt64, [('a', '1')], 'b', '2'), map('b', '2', 'a', '1')));

SELECT 'UInt64 identifier: a stored identifier with other tags:';
SELECT timeSeriesStoreTags(timeSeriesStoreTags(1::UInt64, [('a', '1')]), [('a', '2')]); -- { serverError BAD_ARGUMENTS }

SELECT 'String identifier: the same tags in other forms in one block are one set of tags:';
SELECT groupArray(toString(timeSeriesIdToTags(timeSeriesStoreTags('x', t))))
FROM (SELECT arrayJoin([[('b', '2'), ('a', '1')], [('a', '1'), ('b', '2'), ('a', '1')], [('a', '1'), ('c', ''), ('b', '2')]]) AS t)
SETTINGS max_block_size = 1000;

SELECT 'String identifier: other tags for a new identifier in the same block:';
SELECT max(timeSeriesStoreTags('x', t))
FROM (SELECT arrayJoin([[('a', '1')], [('a', '2')]]) AS t)
SETTINGS max_block_size = 1000; -- { serverError BAD_ARGUMENTS }

SELECT 'String identifier: a stored identifier with the same tags as a map:';
SELECT timeSeriesIdToTags(timeSeriesStoreTags(timeSeriesStoreTags('x', [('a', '1')], 'b', '2'), map('b', '2', 'a', '1')));

SELECT 'String identifier: a stored identifier with other tags:';
SELECT timeSeriesStoreTags(timeSeriesStoreTags('x', [('a', '1')]), [('a', '2')]); -- { serverError BAD_ARGUMENTS }

SELECT 'Constant identifier with other tags in several rows:';
SELECT sum(timeSeriesStoreTags(5, [('a', toString(number))])) FROM numbers(2); -- { serverError BAD_ARGUMENTS }

SELECT 'Constant identifier with the same tags in several rows:';
SELECT sum(timeSeriesStoreTags(5, [('a', toString(number % 1))])) FROM numbers(3);

SELECT 'Identifiers stored in an earlier block with the same tags:';
SELECT count(), uniqExact(timeSeriesIdToGroup(id))
FROM (SELECT timeSeriesStoreTags(intDiv(number, 2), [('a', toString(intDiv(number, 2)))]) AS id FROM numbers(10))
SETTINGS max_block_size = 1, max_threads = 1;

SELECT 'Identifiers stored in an earlier block with other tags:';
SELECT sum(timeSeriesStoreTags(intDiv(number, 2), [('a', toString(number))])) FROM numbers(10)
SETTINGS max_block_size = 1, max_threads = 1; -- { serverError BAD_ARGUMENTS }
