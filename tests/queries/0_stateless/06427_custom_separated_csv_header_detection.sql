SET format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ';', format_csv_delimiter = ',';
SET input_format_custom_detect_header = 1, optimize_count_from_files = 1;

-- An unquoted comma belongs to the column name or type.
SELECT * FROM format(CustomSeparated, 'id;amount, EUR\n1;2.5\n') FORMAT TabSeparatedWithNames;
SELECT * FROM format(CustomSeparatedIgnoreSpaces, 'a;b\nDecimal(10, 2);String\n1.5;x\n') FORMAT TabSeparatedWithNamesAndTypes;

-- Quoted names still need CSV unescaping.
SELECT * FROM format(CustomSeparated, 'id;"a""b, c"\n1;2\n') FORMAT TabSeparatedWithNames;

INSERT INTO FUNCTION file(currentDatabase() || '_06427.txt', RawBLOB)
SELECT 'id;amount, EUR\n1;2.5\n3;4.5\n' SETTINGS engine_file_truncate_on_insert = 1;
SELECT count() FROM file(currentDatabase() || '_06427.txt', CustomSeparated);
