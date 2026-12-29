-- The row numbers of the Pretty formats in a cell of their own, the dots after them, and the dark frame.

SET output_format_pretty_color = 0;

SELECT 'The defaults: the numbers are right-aligned in a cell with its own name';
SELECT number AS n, 'x' AS s FROM numbers(10) FORMAT Pretty;
SELECT number AS n, 'x' AS s FROM numbers(10) FORMAT PrettyCompact;
SELECT number AS n, 'x' AS s FROM numbers(10) FORMAT PrettySpace;

SELECT 'The defaults with color: the frame and the row numbers are dark';
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT Pretty SETTINGS output_format_pretty_color = 1;
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT PrettyCompact SETTINGS output_format_pretty_color = 1;
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT PrettySpace SETTINGS output_format_pretty_color = 1;

SELECT 'The frame is not dark';
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT Pretty SETTINGS output_format_pretty_color = 1, output_format_pretty_wireframe_dark_color = 0;
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT PrettyCompact SETTINGS output_format_pretty_color = 1, output_format_pretty_wireframe_dark_color = 0;
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT PrettySpace SETTINGS output_format_pretty_color = 1, output_format_pretty_wireframe_dark_color = 0;

SELECT 'The look before version 27.1';
SELECT number AS n, 'x' AS s FROM numbers(10) FORMAT Pretty SETTINGS compatibility = '26.12';
SELECT number AS n, 'x' AS s FROM numbers(10) FORMAT PrettyCompact SETTINGS compatibility = '26.12';
SELECT number AS n, 'x' AS s FROM numbers(10) FORMAT PrettySpace SETTINGS compatibility = '26.12';
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT Pretty SETTINGS compatibility = '26.12', output_format_pretty_color = 1;
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT PrettyCompact SETTINGS compatibility = '26.12', output_format_pretty_color = 1;
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT PrettySpace SETTINGS compatibility = '26.12', output_format_pretty_color = 1;

SELECT 'ASCII';
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT Pretty SETTINGS output_format_pretty_grid_charset = 'ASCII';
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT PrettyCompact SETTINGS output_format_pretty_grid_charset = 'ASCII';
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT PrettySpace SETTINGS output_format_pretty_grid_charset = 'ASCII';

SELECT 'Dots after the numbers in the cell';
SELECT number AS n, 'x' AS s FROM numbers(10) FORMAT Pretty SETTINGS output_format_pretty_dots_after_row_numbers = 1;
SELECT number AS n, 'x' AS s FROM numbers(10) FORMAT PrettyCompact SETTINGS output_format_pretty_dots_after_row_numbers = 1;
SELECT number AS n, 'x' AS s FROM numbers(10) FORMAT PrettySpace SETTINGS output_format_pretty_dots_after_row_numbers = 1;

SELECT 'The numbers to the left of the table, without dots';
SELECT number AS n, 'x' AS s FROM numbers(10) FORMAT Pretty SETTINGS output_format_pretty_row_numbers_inside_table = 0;
SELECT number AS n, 'x' AS s FROM numbers(10) FORMAT PrettyCompact SETTINGS output_format_pretty_row_numbers_inside_table = 0;
SELECT number AS n, 'x' AS s FROM numbers(10) FORMAT PrettySpace SETTINGS output_format_pretty_row_numbers_inside_table = 0;

SELECT 'The numbers to the left of the table, with dots';
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT Pretty SETTINGS output_format_pretty_row_numbers_inside_table = 0, output_format_pretty_dots_after_row_numbers = 1;
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT PrettyCompact SETTINGS output_format_pretty_row_numbers_inside_table = 0, output_format_pretty_dots_after_row_numbers = 1;
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT PrettySpace SETTINGS output_format_pretty_row_numbers_inside_table = 0, output_format_pretty_dots_after_row_numbers = 1;

SELECT 'Without row numbers there is no cell, and the other two settings have nothing to change';
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT Pretty SETTINGS output_format_pretty_row_numbers = 0, output_format_pretty_dots_after_row_numbers = 1;
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT PrettyCompact SETTINGS output_format_pretty_row_numbers = 0, output_format_pretty_dots_after_row_numbers = 1;
SELECT number AS n, 'x' AS s FROM numbers(2) FORMAT PrettySpace SETTINGS output_format_pretty_row_numbers = 0, output_format_pretty_dots_after_row_numbers = 1;

SELECT 'Names in the footer, subcolumns of a named Tuple';
SET output_format_pretty_display_footer_column_names_min_rows = 1;
SELECT number AS n, (number, 'y')::Tuple(a UInt64, b String) AS t FROM numbers(2) FORMAT Pretty;
SELECT number AS n, (number, 'y')::Tuple(a UInt64, b String) AS t FROM numbers(2) FORMAT PrettyCompact;
SELECT number AS n, (number, 'y')::Tuple(a UInt64, b String) AS t FROM numbers(2) FORMAT PrettySpace;
SELECT number AS n, (number, 'y')::Tuple(a UInt64, b String) AS t FROM numbers(2) FORMAT Pretty SETTINGS output_format_pretty_color = 1;
SELECT number AS n, (number, 'y')::Tuple(a UInt64, b String) AS t FROM numbers(2) FORMAT PrettyCompact SETTINGS output_format_pretty_color = 1;
SELECT number AS n, (number, 'y')::Tuple(a UInt64, b String) AS t FROM numbers(2) FORMAT PrettySpace SETTINGS output_format_pretty_color = 1;

SELECT 'A value of several lines with a tab';
SELECT 'first\n\tsecond' AS a, 'z' AS b FROM numbers(2) FORMAT Pretty;
SELECT 'first\n\tsecond' AS a, 'z' AS b FROM numbers(2) FORMAT PrettyCompact;
SELECT 'first\n\tsecond' AS a, 'z' AS b FROM numbers(2) FORMAT PrettySpace;
