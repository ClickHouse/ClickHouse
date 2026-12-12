-- The categories, the series and the rows of a heatmap of the `Chart` format are told apart the way `GROUP BY` does it.
-- A column can keep the same `JSON` object in different ways: a path is a dynamic path in one column
-- and is in the shared data in another one. It is still one category, one series and one row.

SET chart_output = 'unicode', output_format_pretty_color = 0, chart_text_width = 50, chart_text_height = 8;

SELECT '-- the same object from two columns that keep its paths differently: one bar of the sum';
SELECT CAST(['{"a":1}', '{"a":1,"b":2}'], 'Array(JSON(max_dynamic_paths=1))')[2] AS category, 1 AS value
UNION ALL
SELECT CAST(['{"b":2}', '{"a":1,"b":2}'], 'Array(JSON(max_dynamic_paths=1))')[2] AS category, 10 AS value
FORMAT Chart SETTINGS max_threads = 1;

SELECT '-- the same for the series: one line';
SELECT number AS x, CAST(['{"a":1}', '{"a":1,"b":2}'], 'Array(JSON(max_dynamic_paths=1))')[2] AS series, number AS value FROM numbers(3)
UNION ALL
SELECT number + 3 AS x, CAST(['{"b":2}', '{"a":1,"b":2}'], 'Array(JSON(max_dynamic_paths=1))')[2] AS series, number + 3 AS value FROM numbers(3)
FORMAT Chart SETTINGS max_threads = 1;

SELECT '-- and for the rows of a heatmap: one row';
SELECT number AS x, CAST(['{"a":1}', '{"a":1,"b":2}'], 'Array(JSON(max_dynamic_paths=1))')[2] AS row FROM numbers(3)
UNION ALL
SELECT number AS x, CAST(['{"b":2}', '{"a":1,"b":2}'], 'Array(JSON(max_dynamic_paths=1))')[2] AS row FROM numbers(3)
FORMAT Chart SETTINGS chart_type = 'heatmap', max_threads = 1;

SELECT '-- different objects are different bars, and the order of the keys in the text of an object does not matter';
SELECT arrayJoin(CAST(['{"a":1,"b":2}', '{"a":1,"b":3}', '{"a":1}', '{"b":2,"a":1}'], 'Array(JSON)')) AS category, 1 AS value FORMAT Chart;

SELECT '-- a value of `Dynamic` that is a variant in one column and is in the shared variant in another one: one bar';
SELECT [CAST(toUInt8(1), 'Dynamic(max_types=1)'), CAST('a', 'Dynamic(max_types=1)')][2] AS category, 1 AS value
UNION ALL
SELECT [CAST('a', 'Dynamic(max_types=1)'), CAST(toUInt8(1), 'Dynamic(max_types=1)')][1] AS category, 10 AS value
FORMAT Chart SETTINGS max_threads = 1;

SELECT '-- values of different types with the same text are different bars';
SELECT arrayJoin([CAST(toUInt8(1), 'Dynamic'), CAST(toString(1), 'Dynamic'), CAST(toUInt8(1), 'Dynamic')]) AS category, 1 AS value FORMAT Chart;
