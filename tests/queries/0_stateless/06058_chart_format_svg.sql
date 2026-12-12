-- The `svg` output of the `Chart` format.

SET chart_output = 'svg', chart_image_width = 240, chart_image_height = 120;

SELECT '-- line';
SELECT number AS x, number * number AS y FROM numbers(5) FORMAT Chart;

SELECT '-- line, two series, a title';
SELECT number AS x, number AS up, 4 - number AS down FROM numbers(5) FORMAT Chart SETTINGS chart_title = 'Two lines';

SELECT '-- horizontal bars';
SELECT ['a', 'b', 'c'][number + 1] AS name, [3, -1, 2][number + 1] AS value FROM numbers(3) FORMAT Chart;

SELECT '-- vertical bars over dates';
SELECT toDate('2026-02-01') + number AS day, number + 1 AS value FROM numbers(3) FORMAT Chart SETTINGS chart_type = 'bar';

SELECT '-- scatter';
SELECT [3, 1, 2][number + 1] AS x, [1, 2, 3][number + 1] AS y FROM numbers(3) FORMAT Chart;

SELECT '-- no data';
SELECT number AS x, number AS y FROM numbers(3) WHERE 0 FORMAT Chart;

SELECT '-- the text from the data and from the settings is escaped';
SELECT '<script>alert(1)</script>&"\'' AS `<b>name</b>`, 1 AS `</text><script>` FORMAT Chart SETTINGS chart_title = '</title><script>alert(2)</script>&amp;';

SELECT '-- control characters and invalid UTF-8 do not get into the document';
SELECT 'a\0b\x01c\nd\xFFe' AS name, 1 AS value FORMAT Chart;

SELECT '-- the default is svg if the output is not a terminal';
SELECT number AS x, number AS y FROM numbers(3) FORMAT Chart SETTINGS chart_output = 'auto';
