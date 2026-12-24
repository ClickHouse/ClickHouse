-- The functions working with groups of tags also accept the tags themselves:
-- Map(String, String) or Array(Tuple(String, String)). Then they return Map(String, String) instead of a group.

SELECT timeSeriesRemoveTag(map('__name__', 'up', 'env', 'dev', 'job', 'api'), 'env') AS res, toTypeName(res);
SELECT timeSeriesRemoveTags(map('__name__', 'up', 'env', 'dev', 'job', 'api'), ['env', 'job', 'nonexistent']);
SELECT timeSeriesRemoveAllTagsExcept(map('__name__', 'up', 'env', 'dev', 'job', 'api'), ['env', 'nonexistent']);
SELECT timeSeriesCopyTag(map('__name__', 'up', 'env', 'dev'), map('__name__', 'down', 'code', '404'), '__name__');
SELECT timeSeriesCopyTags(map('__name__', 'up', 'env', 'dev'), map('__name__', 'down', 'code', '404'), ['__name__', 'code', 'env']);
SELECT timeSeriesJoinTags(map('__name__', 'up', 'a', '1', 'b', '2'), 'joined', '-', ['a', 'nonexistent', 'b']);
SELECT timeSeriesReplaceTag(map('__name__', 'up', 'service', 'a:c'), 'foo', '$1', 'service', '(.*):.*');
SELECT timeSeriesExtractTag(map('__name__', 'up', 'env', 'dev'), 'env') AS res, toTypeName(res), timeSeriesExtractTag(map('__name__', 'up'), 'env');
SELECT timeSeriesTagsToSamplingKey(map('__name__', 'http_requests_count', 'env', 'dev', 'region', 'eu'));
-- The tags can also be passed as separate arguments, a tag with a NULL value is ignored.
SELECT timeSeriesTagsToSamplingKey([('region', 'eu'), ('env', 'dev')], '__name__', 'http_requests_count', 'job', NULL);
SELECT timeSeriesThrowDuplicateSeriesIf(0, map('__name__', 'up'));
SELECT timeSeriesThrowDuplicateSeriesIf(number = 2, map('instance', toString(number))) FROM numbers(4); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

-- The tags can be an array of pairs or a map with other types of strings. They are sorted, and tags with empty values are removed.
SELECT timeSeriesRemoveTag([('job', 'api'), ('env', ''), ('__name__', 'up')], 'nonexistent');
SELECT timeSeriesRemoveTag(CAST(map('job', 'api', '__name__', 'up') AS Map(LowCardinality(String), String)), 'nonexistent');
SELECT timeSeriesRemoveTag([('a', '1'), ('a', '2')], 'nonexistent'); -- { serverError BAD_ARGUMENTS }

-- One of two sets of tags can be constant.
SELECT timeSeriesCopyTag(map('__name__', 'up'), map('instance', toString(number)), 'instance') FROM numbers(2);
SELECT timeSeriesCopyTags(map('__name__', 'up', 'instance', toString(number)), map('instance', 'none', 'job', 'api'), ['instance', 'job']) FROM numbers(2);

-- The results are the same as with groups.
SELECT count(),
       countIf(timeSeriesRemoveTag(tags, 'a') = timeSeriesGroupToTags(timeSeriesRemoveTag(group, 'a'))),
       countIf(timeSeriesRemoveTags(tags, ['a', 'c']) = timeSeriesGroupToTags(timeSeriesRemoveTags(group, ['a', 'c']))),
       countIf(timeSeriesRemoveAllTagsExcept(tags, ['a', 'c']) = timeSeriesGroupToTags(timeSeriesRemoveAllTagsExcept(group, ['a', 'c']))),
       countIf(timeSeriesCopyTag(tags, other_tags, 'b') = timeSeriesGroupToTags(timeSeriesCopyTag(group, other_group, 'b'))),
       countIf(timeSeriesCopyTags(tags, other_tags, ['a', 'b', 'd']) = timeSeriesGroupToTags(timeSeriesCopyTags(group, other_group, ['a', 'b', 'd']))),
       countIf(timeSeriesJoinTags(tags, 'd', '/', ['c', 'a']) = timeSeriesGroupToTags(timeSeriesJoinTags(group, 'd', '/', ['c', 'a']))),
       countIf(timeSeriesReplaceTag(tags, 'd', 'x$1', 'c', '(.*)[05]') = timeSeriesGroupToTags(timeSeriesReplaceTag(group, 'd', 'x$1', 'c', '(.*)[05]'))),
       countIf(timeSeriesExtractTag(tags, 'b') = timeSeriesExtractTag(group, 'b')),
       countIf(timeSeriesTagsToSamplingKey(tags) = timeSeriesGroupToSamplingKey(group))
FROM
(
    SELECT map('a', toString(number % 2), 'b', toString(number % 3), 'c', toString(number)) AS tags,
           map('b', toString(number % 5), 'd', toString(number % 7)) AS other_tags,
           timeSeriesTagsToGroup(tags) AS group,
           timeSeriesTagsToGroup(other_tags) AS other_group
    FROM numbers(100)
);

-- With the tags themselves the functions don't use the query context, so they can be evaluated during analysis.
SELECT isConstant(timeSeriesRemoveTag(map('a', '1', 'b', '2'), 'a'));

-- They are also deterministic, so they can be used in the key of a table.
DROP TABLE IF EXISTS tags_table;
CREATE TABLE tags_table (tags Map(String, String)) ENGINE = MergeTree ORDER BY timeSeriesTagsToSamplingKey(tags);
INSERT INTO tags_table VALUES (map('job', 'api')), (map('job', 'db'));
SELECT tags FROM tags_table ORDER BY toString(tags);
DROP TABLE tags_table;

-- A Variant can hold both the tags and a group.
SELECT timeSeriesExtractTag(tags_or_group, 'job')
FROM (SELECT arrayJoin([map('job', 'api')::Variant(Map(String, String), UInt64),
                        timeSeriesTagsToGroup(map('job', 'db'))::Variant(Map(String, String), UInt64)]) AS tags_or_group);

SELECT timeSeriesRemoveTag('abc', 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesCopyTag(map('a', '1'), timeSeriesTagsToGroup(map('a', '1')), 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
