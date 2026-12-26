-- Column names follow output_format_markdown_escape_special_characters too
SELECT 'a|b' AS `first|second` FORMAT Markdown SETTINGS output_format_markdown_escape_special_characters = 1;
SELECT 1 AS `x_y`, 'v' AS `*b*` FORMAT Markdown SETTINGS output_format_markdown_escape_special_characters = 1;
SELECT 1 AS `a\nb` FORMAT Markdown SETTINGS output_format_markdown_escape_special_characters = 1;
SELECT 'a|b' AS `first|second` FORMAT Markdown SETTINGS output_format_markdown_escape_special_characters = 0;
