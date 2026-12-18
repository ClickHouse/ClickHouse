-- The `unicode` output of the `Chart` format draws a combining character in the cell of the character before it:
-- `src/Formats/ChartUnicode.cpp`, `Canvas::text` -- "A combining character belongs to the cell of the previous character".
-- A combining character that has no character before it in the same text has no cell, so it is dropped.
-- A combining character takes no cell of its own, so the texts around it keep their places.
-- The charts of the first cases have no data on purpose: then the picture is only the texts of the title and of the axis.

SET chart_output = 'unicode', output_format_pretty_color = 0, chart_text_width = 20, chart_text_height = 5;

SELECT '-- a base character with a combining character: both are written in the cell of the base character';
SELECT 1 AS x, 1 AS y WHERE 0 FORMAT Chart SETTINGS chart_title = 'x\xCC\x81y';

SELECT '-- two combining characters after the same base character: both are written in its cell, in their order';
SELECT 1 AS x, 1 AS y WHERE 0 FORMAT Chart SETTINGS chart_title = 'x\xCC\x81\xCC\x82y';

SELECT '-- a combining character at the beginning of a text: there is no cell for it, so it is dropped';
SELECT 1 AS x, 1 AS y WHERE 0 FORMAT Chart SETTINGS chart_title = '\xCC\x81xy';

SELECT '-- a combining character takes no cell: the names of the categories are aligned by the base characters';
SELECT ['a\xCC\x81', 'bb'][number + 1] AS name, [1, 2][number + 1] AS value FROM numbers(2) FORMAT Chart;
