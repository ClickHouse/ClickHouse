-- Tags: no-fasttest
-- Totals and Extremes print below the main output, so they get their own row budget: the main
-- output exhausting `output_format_pretty_max_rows` used to hide their rows for good.

SET output_format_pretty_color = 0;
SET output_format_pretty_squash_consecutive_ms = 0;
SET output_format_pretty_max_rows = 2;

SELECT number, count() FROM numbers(5) GROUP BY number WITH TOTALS ORDER BY number FORMAT PrettyCompactMonoBlock;

SET extremes = 1;
SELECT number FROM numbers(5) ORDER BY number FORMAT PrettyCompactMonoBlock;

-- Short results fall back to the Vertical layout, whose nested formatter used to number the Totals and Extremes rows
-- after the main output's and hide them past `output_format_pretty_max_rows` as well.
SET output_format_pretty_fallback_to_vertical = 1;
SET output_format_pretty_fallback_to_vertical_min_table_width = 0;
SET output_format_pretty_fallback_to_vertical_min_columns = 1;
SET output_format_pretty_fallback_to_vertical_max_rows_per_chunk = 10;
SELECT number, count() AS n FROM numbers(5) GROUP BY number WITH TOTALS ORDER BY number FORMAT PrettyCompactMonoBlock;

-- The main output has too many rows for the Vertical layout, so the short Totals and Extremes keep its table layout.
SET output_format_pretty_fallback_to_vertical_max_rows_per_chunk = 3;
SELECT number, count() AS n FROM numbers(5) GROUP BY number WITH TOTALS ORDER BY number FORMAT PrettyCompactMonoBlock;
