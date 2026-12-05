-- The functions working with groups of tags also accept the tags themselves:
-- Map(String, String) or Array(Tuple(String, String)). Then they return Map(String, String) instead of a group.

SELECT 'timeSeriesRemoveTag:';
SELECT timeSeriesRemoveTag(map('__name__', 'up', 'env', 'dev', 'job', 'api'), 'env') AS res, toTypeName(res);
SELECT timeSeriesRemoveTag(map('__name__', 'up', 'env', 'dev'), 'nonexistent');
SELECT timeSeriesRemoveTag([('job', 'api'), ('__name__', 'up')], 'job') AS res, toTypeName(res);

SELECT '';
SELECT 'timeSeriesRemoveTags:';
SELECT timeSeriesRemoveTags(map('__name__', 'up', 'env', 'dev', 'job', 'api'), ['env', 'job', 'nonexistent']) AS res, toTypeName(res);
SELECT timeSeriesRemoveTags(map('__name__', 'up', 'env', 'dev', 'job', 'api'), []);

SELECT '';
SELECT 'timeSeriesRemoveAllTagsExcept:';
SELECT timeSeriesRemoveAllTagsExcept(map('__name__', 'up', 'env', 'dev', 'job', 'api'), ['env', 'nonexistent']) AS res, toTypeName(res);
SELECT timeSeriesRemoveAllTagsExcept(map('__name__', 'up', 'env', 'dev', 'job', 'api'), []);

SELECT '';
SELECT 'timeSeriesCopyTag:';
SELECT timeSeriesCopyTag(map('__name__', 'up', 'env', 'dev'), map('__name__', 'down', 'code', '404'), '__name__') AS res, toTypeName(res);
SELECT timeSeriesCopyTag(map('__name__', 'up', 'env', 'dev'), map('__name__', 'down', 'code', '404'), 'code');
SELECT timeSeriesCopyTag(map('__name__', 'up', 'env', 'dev'), map('__name__', 'down', 'code', '404'), 'env');
SELECT timeSeriesCopyTag(map('__name__', 'up', 'env', 'dev'), [('code', '404'), ('__name__', 'down')], 'code');

SELECT '';
SELECT 'timeSeriesCopyTags:';
SELECT timeSeriesCopyTags(map('__name__', 'up', 'env', 'dev'), map('__name__', 'down', 'code', '404'), ['__name__', 'code', 'env']) AS res, toTypeName(res);
SELECT timeSeriesCopyTags(map('__name__', 'up', 'env', 'dev'), map('__name__', 'down', 'code', '404'), []);

SELECT '';
SELECT 'timeSeriesJoinTags:';
SELECT timeSeriesJoinTags(map('__name__', 'up', 'a', '1', 'b', '2'), 'joined', '-', ['a', 'nonexistent', 'b']) AS res, toTypeName(res);
SELECT timeSeriesJoinTags(map('__name__', 'up', 'a', '1'), 'a', '', ['nonexistent']);

SELECT '';
SELECT 'timeSeriesReplaceTag:';
SELECT timeSeriesReplaceTag(map('__name__', 'up', 'service', 'a:c'), 'foo', '$1', 'service', '(.*):.*') AS res, toTypeName(res);
SELECT timeSeriesReplaceTag(map('__name__', 'up', 'service', 'a:c'), 'foo', '$1', 'service', 'x(.*)');

SELECT '';
SELECT 'timeSeriesExtractTag:';
SELECT timeSeriesExtractTag(map('__name__', 'up', 'env', 'dev'), 'env') AS res, toTypeName(res);
SELECT timeSeriesExtractTag(map('__name__', 'up', 'env', 'dev'), 'nonexistent');
SELECT timeSeriesExtractTag([('env', 'dev'), ('__name__', 'up')], '__name__');

SELECT '';
SELECT 'timeSeriesGroupToSamplingKey:';
SELECT timeSeriesGroupToSamplingKey(map('__name__', 'http_requests_count', 'env', 'dev', 'region', 'eu')) AS res, toTypeName(res);
SELECT timeSeriesGroupToSamplingKey(map('region', 'eu', 'env', 'dev', '__name__', 'http_requests_count'))
       = timeSeriesGroupToSamplingKey(timeSeriesTagsToGroup([('region', 'eu'), ('env', 'dev')], '__name__', 'http_requests_count'));

SELECT '';
SELECT 'timeSeriesThrowDuplicateSeriesIf:';
SELECT timeSeriesThrowDuplicateSeriesIf(0, map('__name__', 'up'));
SELECT timeSeriesThrowDuplicateSeriesIf(1, map('__name__', 'up')); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }
SELECT timeSeriesThrowDuplicateSeriesIf(number = 2, map('instance', toString(number))) FROM numbers(4); -- { serverError CANNOT_EXECUTE_PROMQL_QUERY }

SELECT '';
SELECT 'The tags are normalized:';
SELECT timeSeriesRemoveTag(map('b', '2', 'a', '1', 'c', ''), 'nonexistent');
SELECT timeSeriesRemoveTag([('a', '1'), ('b', '2'), ('a', '1')], 'nonexistent');
SELECT timeSeriesRemoveTag([], 'nonexistent');
SELECT timeSeriesRemoveTag([('a', '1'), ('a', '2')], 'nonexistent'); -- { serverError BAD_ARGUMENTS }

SELECT '';
SELECT 'Other types of strings:';
SELECT timeSeriesRemoveTag(CAST(map('__name__', 'up', 'env', 'dev') AS Map(LowCardinality(String), String)), 'env') AS res, toTypeName(res);
SELECT timeSeriesRemoveTag(CAST(map('__name__', 'up', 'env', 'dev') AS Map(FixedString(10), String)), 'env') AS res, toTypeName(res);

SELECT '';
SELECT 'Non-constant tags:';
SELECT timeSeriesRemoveTag(map('__name__', 'up', 'instance', toString(number)), '__name__') FROM numbers(3);
SELECT timeSeriesCopyTag(map('__name__', 'up'), map('instance', toString(number)), 'instance') FROM numbers(3);
SELECT timeSeriesCopyTags(map('__name__', 'up', 'instance', toString(number)), map('instance', 'none', 'job', 'api'), ['instance', 'job']) FROM numbers(3);
SELECT timeSeriesExtractTag(map('instance', toString(number), 'even', if(number % 2 = 0, 'yes', '')), 'even') FROM numbers(3);

SELECT '';
SELECT 'The same results as with groups:';
SELECT count(),
       countIf(timeSeriesRemoveTag(tags, 'a') = timeSeriesGroupToTags(timeSeriesRemoveTag(group, 'a'))),
       countIf(timeSeriesRemoveTags(tags, ['a', 'c']) = timeSeriesGroupToTags(timeSeriesRemoveTags(group, ['a', 'c']))),
       countIf(timeSeriesRemoveAllTagsExcept(tags, ['a', 'c']) = timeSeriesGroupToTags(timeSeriesRemoveAllTagsExcept(group, ['a', 'c']))),
       countIf(timeSeriesCopyTag(tags, other_tags, 'b') = timeSeriesGroupToTags(timeSeriesCopyTag(group, other_group, 'b'))),
       countIf(timeSeriesCopyTags(tags, other_tags, ['a', 'b', 'd']) = timeSeriesGroupToTags(timeSeriesCopyTags(group, other_group, ['a', 'b', 'd']))),
       countIf(timeSeriesJoinTags(tags, 'd', '/', ['c', 'a']) = timeSeriesGroupToTags(timeSeriesJoinTags(group, 'd', '/', ['c', 'a']))),
       countIf(timeSeriesReplaceTag(tags, 'd', 'x$1', 'c', '(.*)[05]') = timeSeriesGroupToTags(timeSeriesReplaceTag(group, 'd', 'x$1', 'c', '(.*)[05]'))),
       countIf(timeSeriesExtractTag(tags, 'b') = timeSeriesExtractTag(group, 'b')),
       countIf(timeSeriesGroupToSamplingKey(tags) = timeSeriesGroupToSamplingKey(group))
FROM
(
    SELECT map('a', toString(number % 2), 'b', toString(number % 3), 'c', toString(number)) AS tags,
           map('b', toString(number % 5), 'd', toString(number % 7)) AS other_tags,
           timeSeriesTagsToGroup(tags) AS group,
           timeSeriesTagsToGroup(other_tags) AS other_group
    FROM numbers(100)
);

SELECT '';
SELECT 'Tags from a table:';
DROP TABLE IF EXISTS tags_table;
CREATE TABLE tags_table (id UInt64, tags Map(LowCardinality(String), String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO tags_table VALUES (1, map('__name__', 'up', 'job', 'api')), (2, map('__name__', 'up', 'job', 'db')), (3, map('__name__', 'down', 'job', 'api'));
SELECT id, timeSeriesRemoveTag(tags, '__name__') AS res, toTypeName(res), timeSeriesExtractTag(tags, 'job') FROM tags_table ORDER BY id;
SELECT timeSeriesRemoveAllTagsExcept(tags, ['job']) AS by_job, count() FROM tags_table GROUP BY by_job ORDER BY toString(by_job);
DROP TABLE tags_table;

SELECT '';
SELECT 'With the tags themselves the functions are evaluated during analysis:';
SELECT isConstant(timeSeriesRemoveTag(map('a', '1', 'b', '2'), 'a')),
       isConstant(timeSeriesExtractTag(map('a', '1', 'b', '2'), 'a')),
       isConstant(timeSeriesGroupToSamplingKey(map('a', '1', 'b', '2')));

SELECT '';
SELECT 'Wrong arguments:';
SELECT timeSeriesRemoveTag('abc', 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesRemoveTag(map('a', 1), 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesRemoveTag(map('a', '1'), ''); -- { serverError BAD_ARGUMENTS }
SELECT timeSeriesCopyTag(map('a', '1'), timeSeriesTagsToGroup(map('a', '1')), 'a'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT timeSeriesCopyTags(timeSeriesTagsToGroup(map('a', '1')), map('a', '1'), ['a']); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
