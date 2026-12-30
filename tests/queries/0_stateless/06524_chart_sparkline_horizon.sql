SET chart_output = 'unicode', output_format_pretty_color = 0, chart_text_width = 44, chart_text_height = 0;

-- A single sparkline fits on one line. With no X column the row number is X.
SELECT number % 4 AS saw FROM numbers(12) FORMAT Chart SETTINGS chart_type = 'sparkline';

-- Independent ranges, a constant, an isolated point and a gap on a common X axis.
SELECT number AS x, number AS small, number * 1000 AS large, 10 AS flat,
    if(number = 5, 1, NULL) AS point, if(number = 5, NULL, number) AS gap
FROM numbers(11) ORDER BY x DESC
FORMAT Chart SETTINGS chart_type = 'sparkline', max_block_size = 2;

-- The long form keeps the order of the series and sorts the dates within each series.
SELECT toDate('2026-01-01') + (10 - number % 11) AS day, if(number < 11, 'B', 'A') AS topic, number % 11 AS views
FROM numbers(22)
FORMAT Chart SETTINGS chart_type = 'sparkline', chart_title = 'Daily views';

-- The same column roles as a heatmap with a row per topic.
SELECT toDate('2026-01-01') + (10 - number % 11) AS day, if(number < 11, 'B', 'A') AS topic, number % 11 AS views
FROM numbers(22)
FORMAT Chart SETTINGS chart_type = 'horizon', chart_x = 'day', chart_y = 'topic', chart_value = 'views', chart_title = 'Daily views';

-- Both signs use the same scale, shared between rows. Zero has no fill.
SELECT number AS x, toInt64(number) - 6 AS a, 3 - intDiv(toInt64(number), 2) AS b, 0 AS zero
FROM numbers(13) FORMAT Chart SETTINGS chart_type = 'horizon', chart_text_height = 13;

SELECT number AS x, toInt64(number) - 3 AS y FROM numbers(7)
FORMAT Chart SETTINGS chart_type = 'horizon', output_format_pretty_grid_charset = 'ASCII';

-- All points at one X still show the peak.
SELECT 1 AS x, arrayJoin([0, -6, 1]) AS y FORMAT Chart SETTINGS chart_type = 'horizon';
SELECT number AS x, 0 AS y FROM numbers(3) FORMAT Chart SETTINGS chart_type = 'horizon';
SELECT number AS x, number AS y FROM numbers(0) FORMAT Chart SETTINGS chart_type = 'sparkline';

SELECT 1 AS x, 'a' AS s, 2 AS v FORMAT Chart SETTINGS chart_type = 'sparkline', chart_value = 's'; -- { clientError BAD_ARGUMENTS }
SELECT 1 AS x, 'a' AS s, 2 AS v FORMAT Chart SETTINGS chart_type = 'horizon', chart_y = 's', chart_series = 's', chart_value = 'v'; -- { clientError BAD_ARGUMENTS }
