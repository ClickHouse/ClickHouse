-- Tests for the timeSeriesTagsToMap scalar function.

SELECT 'Combine the tags array with separate tags, sorted, including __name__:';
SELECT timeSeriesTagsToMap([('region', 'eu'), ('env', 'dev')], '__name__', 'http_requests_count');

SELECT 'A Map is accepted as the tags array:';
SELECT timeSeriesTagsToMap(map('region', 'eu', 'env', 'dev'), '__name__', 'http_requests_count');

SELECT 'Only the tags array, no separate pairs:';
SELECT timeSeriesTagsToMap([('b', '2'), ('a', '1')]);

SELECT 'A duplicate tag name is removed:';
SELECT timeSeriesTagsToMap([('job', 'api')], 'job', 'api');

SELECT 'A tag with an empty value is dropped:';
SELECT timeSeriesTagsToMap([('region', 'eu')], 'instance', '');

SELECT 'A NULL tag value means the tag is absent:';
SELECT timeSeriesTagsToMap([('region', 'eu')], 'instance', NULL);

SELECT 'An empty separate value does not conflict with the same tag in the array (the array value wins):';
SELECT timeSeriesTagsToMap(map('__name__', 'bar', 'x', '1'), '__name__', '');

SELECT 'An empty value between two identical tags does not make them conflict:';
SELECT timeSeriesTagsToMap([('a', 'b'), ('a', '')], 'a', 'b');
SELECT timeSeriesTagsToMap([('a', 'b'), ('a', ''), ('a', 'b')]);
SELECT timeSeriesTagsToMap([('a', 'b')], 'a', NULL, 'a', 'b');
SELECT timeSeriesGroupToTags(timeSeriesTagsToGroup([('a', 'b'), ('a', '')], 'a', 'b'));
SELECT timeSeriesTagsToMap([('a', 'b'), ('a', '')], 'a', 'c'); -- { serverError BAD_ARGUMENTS }

SELECT 'Empty input produces an empty map:';
SELECT timeSeriesTagsToMap(CAST([], 'Array(Tuple(String, String))'));

SELECT 'FixedString values in the tags array are normalized:';

WITH
    timeSeriesTagsToMap(
        CAST([('a', 'x')], 'Array(Tuple(FixedString(3), FixedString(3)))')
    ) AS from_array,
    timeSeriesTagsToMap([], toFixedString('a', 3), toFixedString('x', 3)) AS from_arguments
SELECT from_array = from_arguments,
       mapContains(from_array, 'a'),
       mapContains(from_arguments, 'a');

SELECT 'Trailing zero bytes of String values are kept:';

SELECT hex(timeSeriesTagsToMap([('a', concat('x', char(0)))])['a']),
       hex(timeSeriesTagsToMap([], 'a', concat('x', char(0)))['a']);

SELECT 'LowCardinality names and values, NULL and an empty value mean the tag is absent:';

SELECT timeSeriesTagsToMap(tags, '__name__', materialize(toLowCardinality('m')), 'zone', if(number = 1, NULL, 'z')::LowCardinality(Nullable(String)))
FROM
(
    SELECT number, arrayMap(i -> ('t' || toString(9 - i), nullIf(toString((number + i) % 3), '1')), range(number * 2))
        ::Array(Tuple(LowCardinality(String), LowCardinality(Nullable(String)))) AS tags
    FROM numbers(4)
)
ORDER BY number;

SELECT timeSeriesTagsToMap(materialize(map('b', '2', 'a', ''))::Map(LowCardinality(String), LowCardinality(String)), '__name__', 'm');
SELECT timeSeriesTagsToMap(materialize(map('b', '2', 'a', '1'))::Map(LowCardinality(FixedString(3)), LowCardinality(FixedString(3)))) = map('a', '1', 'b', '2');
