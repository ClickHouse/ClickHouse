SELECT n FROM format(Template, 'n UInt8', '7')
SETTINGS format_template_row_format = '${n:Escaped}', format_template_rows_between_delimiter = '';

SELECT n FROM format(Template, 'n UInt8', 'start:7,8:end')
SETTINGS format_template_row_format = '${n:Escaped}', format_template_resultset_format = 'start:${data}:end', format_template_rows_between_delimiter = ',';

SELECT n FROM format(TemplateIgnoreSpaces, 'n UInt8', 'start: 7 :end')
SETTINGS format_template_row_format = '${n:Escaped}', format_template_resultset_format = 'start:${data}:end', format_template_rows_between_delimiter = '';

SELECT n FROM format(Template, 'n UInt8', '7')
SETTINGS format_template_row = 'unused.format', format_template_row_format = '${n:Escaped}'; -- { serverError INVALID_TEMPLATE_FORMAT }

SELECT n FROM format(Template, 'n UInt8', '7')
SETTINGS format_template_row_format = '${n:Escaped}', format_template_resultset = 'unused.format', format_template_resultset_format = '${data}'; -- { serverError INVALID_TEMPLATE_FORMAT }

INSERT INTO FUNCTION file(currentDatabase() || '_06192_template_inline_input.data', 'TabSeparated', 'n UInt8') SELECT 7 SETTINGS engine_file_truncate_on_insert = 1;

-- Auto-detecting the input format probes the schema cache with the positional output template.
SELECT count() FROM file(currentDatabase() || '_06192_template_inline_input.data') FORMAT Template
SETTINGS schema_inference_use_cache_for_file = 1, format_template_row_format = '${0:Escaped}\n';

-- Caching the row count after reading with an explicit schema must also allow positional templates.
SELECT n FROM file(currentDatabase() || '_06192_template_inline_input.data', 'Template', 'n UInt8')
SETTINGS use_cache_for_count_from_files = 1, format_template_row_format = '${0:Escaped}\n', format_template_rows_between_delimiter = '';

SELECT n FROM file(currentDatabase() || '_06192_template_inline_input.data', 'TemplateIgnoreSpaces', 'n UInt8')
SETTINGS use_cache_for_count_from_files = 1, format_template_row_format = '${0:Escaped}', format_template_rows_between_delimiter = '';

-- Inferring the schema itself still requires column names.
SELECT * FROM file(currentDatabase() || '_06192_template_inline_input.data', 'Template')
SETTINGS schema_inference_use_cache_for_file = 1, format_template_row_format = '${0:Escaped}\n', format_template_rows_between_delimiter = ''; -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }

-- Distinct inline row templates must not share an inferred schema for the same file.
SELECT n FROM file(currentDatabase() || '_06192_template_inline_input.data', 'Template')
SETTINGS schema_inference_use_cache_for_file = 1, format_template_row_format = '${n:Escaped}\n', format_template_rows_between_delimiter = '';

SELECT m FROM file(currentDatabase() || '_06192_template_inline_input.data', 'Template')
SETTINGS schema_inference_use_cache_for_file = 1, format_template_row_format = '${m:Escaped}\n', format_template_rows_between_delimiter = '';

-- Distinct inline result-set templates must not share an inferred schema for the same file.
INSERT INTO FUNCTION file(currentDatabase() || '_06192_template_inline_resultset.txt', 'RawBLOB', 's String') SELECT '1\t"hello"\n' SETTINGS engine_file_truncate_on_insert = 1;

SELECT x FROM file(currentDatabase() || '_06192_template_inline_resultset.txt', 'Template')
SETTINGS schema_inference_use_cache_for_file = 1, format_template_resultset_format = '1\t${data}\n', format_template_row_format = '${x:JSON}', format_template_rows_between_delimiter = '';

SELECT x + 1 FROM file(currentDatabase() || '_06192_template_inline_resultset.txt', 'Template')
SETTINGS schema_inference_use_cache_for_file = 1, format_template_resultset_format = '${data}\t"hello"\n', format_template_row_format = '${x:JSON}', format_template_rows_between_delimiter = '';
