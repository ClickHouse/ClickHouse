SET engine_file_truncate_on_insert = 1;
SET input_format_csv_detect_header = 0;
SET input_format_csv_allow_whitespace_or_tab_as_delimiter = 1;
SET input_format_parallel_parsing = 0;
SET use_cache_for_count_from_files = 0;

-- The space is part of the field, so the following quote is literal.
INSERT INTO FUNCTION file(currentDatabase() || '_06564.csv', LineAsString, 's String')
SELECT 'a, "x\nb,y';

SELECT count() FROM file(currentDatabase() || '_06564.csv', CSV, 'a String, b String')
SETTINGS optimize_count_from_files = 0;
SELECT count() FROM file(currentDatabase() || '_06564.csv', CSV, 'a String, b String')
SETTINGS optimize_count_from_files = 1;
