SET format_template_rows_between_delimiter = '\n';

SELECT * FROM format(Template, 'a UInt8, b String', '1;skip,abc\n2;skip,def')
ORDER BY a
SETTINGS format_template_row_format = '${a:CSV};${:CSV},${b:CSV}';

SELECT * FROM format(Template, 'a UInt8', 'one|two||1\nthree||2')
ORDER BY a
SETTINGS format_template_row_format = '${:CSV}||${a:CSV}';

SELECT * FROM format(Template, 'a UInt8', 'header: rows=1\n2!footer;end')
ORDER BY a
SETTINGS format_template_row_format = '${a:CSV}',
         format_template_resultset_format = '${:CSV}: rows=${data}!${:CSV};end';
