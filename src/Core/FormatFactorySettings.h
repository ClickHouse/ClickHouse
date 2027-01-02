#pragma once

/// This header exists so we can share it between multiple setting objects that include format settings

#include <Core/SettingsObsoleteMacros.h>
#include <Core/SettingsFields.h>
#include <Core/Defines.h>
#include <Formats/FormatSettings.h>

// clang-format off
#if defined(__CLION_IDE__)
/// CLion freezes for a minute every time it processes this
#define FORMAT_FACTORY_SETTINGS(M, ALIAS)
#define OBSOLETE_FORMAT_SETTINGS(M, ALIAS)
#else

#define FORMAT_FACTORY_SETTINGS(DECLARE, ALIAS) \
    DECLARE(Char, format_csv_delimiter, ',', R"(
The character to be considered as a delimiter in CSV data. If setting with a string, a string has to have a length of 1.
)", 0) \
    DECLARE(Bool, format_csv_allow_single_quotes, false, R"(
If it is set to true, allow strings in single quotes.
)", 0, \
        {"22.7", true, false, "Most tools don't treat single quote in CSV specially, don't do it by default too"}) \
    DECLARE(Bool, format_csv_allow_double_quotes, true, R"(
If it is set to true, allow strings in double quotes.
)", 0) \
    DECLARE(Bool, input_format_parallel_parsing, true, R"(
Enables or disables order-preserving parallel parsing of data formats. Supported only for [TabSeparated (TSV)](/reference/formats/TabSeparated/TabSeparated), [TSKV](/reference/formats/TabSeparated/TSKV), [CSV](/reference/formats/CSV/CSV) and [JSONEachRow](/reference/formats/JSON/JSONEachRow) formats.

Possible values:

- 1 — Enabled.
- 0 — Disabled.
)", 0) \
    DECLARE(Bool, output_format_parallel_formatting, true, R"(
Enables or disables parallel formatting of data formats. Supported only for [TSV](/reference/formats/TabSeparated/TabSeparated), [TSKV](/reference/formats/TabSeparated/TSKV), [CSV](/reference/formats/CSV/CSV) and [JSONEachRow](/reference/formats/JSON/JSONEachRow) formats.

Possible values:

- 1 — Enabled.
- 0 — Disabled.
)", 0) \
    DECLARE(Bool, output_format_csv_serialize_tuple_into_separate_columns, true, R"(
If it set to true, then bare `Tuple` columns in CSV format are serialized as separate columns (that is, their nesting in the tuple is lost).

This flattening applies only to bare `Tuple`. A `Nullable(Tuple)` is always serialized as a single CSV field (so that NULL and non-null rows occupy the same number of fields), regardless of this setting.
)", 0, \
        {"24.6", true, true, "A new way of how interpret tuples in CSV format was added."}, \
        {"24.3", true, true, "A new way of how interpret tuples in CSV format was added."}) \
    DECLARE(Bool, output_format_csv_header_serialize_tuple_into_separate_columns, true, R"(
When [output_format_csv_serialize_tuple_into_separate_columns](#output_format_csv_serialize_tuple_into_separate_columns) is enabled, the header rows of `CSVWithNames` and `CSVWithNamesAndTypes` flatten each bare `Tuple` column into its leaf fields (dotted names like `t.a`, `t.b`, and the leaf type names), so the header has the same number of columns as the data. A `Nullable(Tuple)` column is never flattened (its data stays a single CSV field), so its header keeps the single top-level column name and type. For `CustomSeparated*` this flattening applies only when `format_custom_escaping_rule = 'CSV'` and `format_custom_field_delimiter` is a single character equal to `format_csv_delimiter`; otherwise (for example the default tab delimiter or `format_custom_field_delimiter = '|'`) the header stays unflattened so it still matches the data. Set it to `0` to keep the previous behavior where the header keeps the single top-level Tuple name and type.

Note: a flattened header is not read back into a Tuple by name when `input_format_with_names_use_header = 1`. To read such data back into a Tuple, either set this setting to `0` on output, or read with `input_format_with_names_use_header = 0` (and, for the `*WithNamesAndTypes` formats `CSVWithNamesAndTypes` and `CustomSeparatedWithNamesAndTypes`, also `input_format_with_types_use_header = 0`, since the flattened types row is otherwise validated against the single top-level Tuple input field and rejected).
)", 0, \
        {"26.7", false, true, "New setting. When output_format_csv_serialize_tuple_into_separate_columns is enabled, the CSVWithNames/CSVWithNamesAndTypes header now flattens Tuple columns into their leaf fields so the header width matches the data. Set to false to restore the previous single-name header."}) \
    DECLARE(Bool, input_format_csv_deserialize_separate_columns_into_tuple, true, R"(
If it set to true, then separate columns written in CSV format can be deserialized to Tuple column.

This applies only to bare `Tuple`. A `Nullable(Tuple)` is always written as a single CSV field (see [output_format_csv_serialize_tuple_into_separate_columns](#output_format_csv_serialize_tuple_into_separate_columns)) and is likewise read back from a single field, never from separate columns, regardless of this setting. Separate-columns parsing is not supported for `Nullable(Tuple)` because a leading `\N` field is ambiguous (it may be the outer NULL of the tuple or the NULL of its first element).

Because a bare `Tuple` then occupies one field per element, a `\N` in the field of a direct top-level element is that element and not the whole column, so [input_format_null_as_default](#input_format_null_as_default) applies to that element. A row that supplies a single field for the whole tuple is short by the remaining elements and is rejected instead of taking the column default. Set this setting to `0` to read such a field as the whole column again. A `\N` in the field of an element of a nested `Tuple` is still read as that whole nested element.
)", 0, \
        {"24.6", true, true, "A new way of how interpret tuples in CSV format was added."}, \
        {"24.3", true, true, "A new way of how interpret tuples in CSV format was added."}) \
    DECLARE(Bool, output_format_csv_crlf_end_of_line, false, R"(
If it is set true, end of line in CSV format will be \\r\\n instead of \\n.
)", 0) \
    DECLARE(Bool, input_format_csv_allow_cr_end_of_line, false, R"(
If it is set true, \\r will be allowed at end of line not followed by \\n
)", 0) \
    DECLARE(Bool, input_format_csv_enum_as_number, false, R"(
Treat inserted enum values in CSV formats as enum indices
)", 0) \
    DECLARE(Bool, input_format_csv_arrays_as_nested_csv, false, R"(
When reading Array from CSV, expect that its elements were serialized in nested CSV and then put into string. Example: \"[\"\"Hello\"\", \"\"world\"\", \"\"42\"\"\"\" TV\"\"]\". Braces around array can be omitted.
)", 0) \
    DECLARE(Bool, input_format_skip_duplicated_fields, false, R"(
Enables or disables skipping the repeated occurrences of a field within one row of input data.

When enabled, a field that appears more than once in a row keeps its first value and its other occurrences are skipped, instead of throwing the `Duplicate field found` exception. Schema inference then infers the type of such a field from its first value.

While `input_format_json_ignore_unnecessary_fields` and `input_format_skip_unknown_fields` are enabled (the default), `JSONEachRow` does not check the fields that follow once all columns of a row were read, so a field repeated there is skipped even when this setting is disabled.

Supported formats:

- `JSONEachRow` and the formats that read JSON objects the same way (`JSONStringsEachRow`, `JSONObjectEachRow`, the rows of `JSON`), including the nested fields read with `input_format_import_nested_json`
- `BSONEachRow`
- `TSKV`
- `Form`
)", 0, \
        {"26.12", false, false, "New setting to skip the repeated occurrences of a field in a row of input data instead of throwing an exception."}) \
    DECLARE(Bool, input_format_skip_unknown_fields, true, R"(
Enables or disables skipping insertion of extra data.

When writing data, ClickHouse throws an exception if input data contain columns that do not exist in the target table. If skipping is enabled, ClickHouse does not insert extra data and does not throw an exception.

Supported formats:

- [JSONEachRow](/reference/formats/JSON/JSONEachRow) (and other JSON formats)
- [BSONEachRow](/reference/formats/BSONEachRow) (and other JSON formats)
- [TSKV](/reference/formats/TabSeparated/TSKV)
- All formats with suffixes WithNames/WithNamesAndTypes
- [MySQLDump](/reference/formats/MySQLDump)
- [Native](/reference/formats/Native)

Possible values:

- 0 — Disabled.
- 1 — Enabled.
)", 0, \
        {"22.6", false, true, "Optimize reading subset of columns for some input formats"}) \
    DECLARE(Bool, input_format_with_names_use_header, true, R"(
Enables or disables checking the column order when inserting data.

To improve insert performance, we recommend disabling this check if you are sure that the column order of the input data is the same as in the target table.

Supported formats:

- [CSVWithNames](/reference/formats/CSV/CSVWithNames)
- [CSVWithNamesAndTypes](/reference/formats/CSV/CSVWithNamesAndTypes)
- [TabSeparatedWithNames](/reference/formats/TabSeparated/TabSeparatedWithNames)
- [TabSeparatedWithNamesAndTypes](/reference/formats/TabSeparated/TabSeparatedWithNamesAndTypes)
- [JSONCompactEachRowWithNames](/reference/formats/JSON/JSONCompactEachRowWithNames)
- [JSONCompactEachRowWithNamesAndTypes](/reference/formats/JSON/JSONCompactEachRowWithNamesAndTypes)
- [JSONCompactStringsEachRowWithNames](/reference/formats/JSON/JSONCompactStringsEachRowWithNames)
- [JSONCompactStringsEachRowWithNamesAndTypes](/reference/formats/JSON/JSONCompactStringsEachRowWithNamesAndTypes)
- [RowBinaryWithNames](/reference/formats/RowBinary/RowBinaryWithNames)
- [RowBinaryWithNamesAndTypes](/reference/formats/RowBinary/RowBinaryWithNamesAndTypes)
- [CustomSeparatedWithNames](/reference/formats/CustomSeparated/CustomSeparatedWithNames)
- [CustomSeparatedWithNamesAndTypes](/reference/formats/CustomSeparated/CustomSeparatedWithNamesAndTypes)

Possible values:

- 0 — Disabled.
- 1 — Enabled.
)", 0, \
        {"20.5", false, true, "Enable using header with names for formats with WithNames/WithNamesAndTypes suffixes"}) \
    DECLARE(Bool, input_format_with_types_use_header, true, R"(
Controls whether format parser should check if data types from the input data match data types from the target table.

Supported formats:

- [CSVWithNamesAndTypes](/reference/formats/CSV/CSVWithNamesAndTypes)
- [TabSeparatedWithNamesAndTypes](/reference/formats/TabSeparated/TabSeparatedWithNamesAndTypes)
- [JSONCompactEachRowWithNamesAndTypes](/reference/formats/JSON/JSONCompactEachRowWithNamesAndTypes)
- [JSONCompactStringsEachRowWithNamesAndTypes](/reference/formats/JSON/JSONCompactStringsEachRowWithNamesAndTypes)
- [RowBinaryWithNamesAndTypes](/reference/formats/RowBinary/RowBinaryWithNamesAndTypes)
- [CustomSeparatedWithNamesAndTypes](/reference/formats/CustomSeparated/CustomSeparatedWithNamesAndTypes)

Possible values:

- 0 — Disabled.
- 1 — Enabled.
)", 0) \
    DECLARE(Bool, input_format_import_nested_json, false, R"(
Enables or disables the insertion of JSON data with nested objects.

Supported formats:

- [JSONEachRow](/reference/formats/JSON/JSONEachRow)

Possible values:

- 0 — Disabled.
- 1 — Enabled.

See also:

- [Usage of Nested Structures](/guides/clickhouse/data-formats/json/formats#accessing-nested-json-objects) with the `JSONEachRow` format.
)", 0) \
    DECLARE(Bool, input_format_defaults_for_omitted_fields, true, R"(
When performing `INSERT` queries, replace omitted input column values with default values of the respective columns. This option applies to [JSONEachRow](/reference/formats/JSON/JSONEachRow) (and other JSON formats), [CSV](/reference/formats/CSV/CSV), [TabSeparated](/reference/formats/TabSeparated/TabSeparated), [TSKV](/reference/formats/TabSeparated/TSKV), [Parquet](/reference/formats/Parquet/Parquet), [Arrow](/reference/formats/Arrow/Arrow), [Avro](/reference/formats/Avro/Avro), [ORC](/reference/formats/ORC), [Native](/reference/formats/Native) formats and formats with `WithNames`/`WithNamesAndTypes` suffixes.

<Note>
When this option is enabled, extended table metadata are sent from server to client. It consumes additional computing resources on the server and can reduce performance.
</Note>

Possible values:

- 0 — Disabled.
- 1 — Enabled.
)", IMPORTANT, \
        {"19.12", false, true, "Enable calculation of complex default expressions for omitted fields for some input formats, because it should be the expected behaviour"}) \
    DECLARE(Bool, input_format_csv_empty_as_default, true, R"(
Treat empty fields in CSV input as default values.
)", 0) \
    DECLARE(Bool, input_format_csv_missing_nullable_as_empty_string, false, R"(
Controls how `Nullable(String)` is read from a missing value in CSV. A missing value is an empty space between/before/after commas, not surrounded by quotes. If this setting is enabled, regardless of the value of `input_format_csv_empty_as_default`, the missing value of `Nullable(String)` will be interpreted as an empty `String`, not as NULL.
)", 0, \
        {"26.7", false, false, "New setting to read a missing value of `Nullable(String)` from CSV as an empty string instead of NULL."}) \
    DECLARE(Bool, input_format_tsv_empty_as_default, false, R"(
Treat empty fields in TSV input as default values.
)", 0) \
    DECLARE(Bool, input_format_tsv_enum_as_number, false, R"(
Treat inserted enum values in TSV formats as enum indices.
)", 0) \
    DECLARE(Bool, input_format_null_as_default, true, R"(
Enables or disables the initialization of [NULL](/reference/syntax#literals) fields with [default values](/reference/statements/create/table#default_values), if data type of these fields is not [nullable](/reference/data-types/nullable).
If column type is not nullable and this setting is disabled, then inserting `NULL` causes an exception. If column type is nullable, or is [Dynamic](/reference/data-types/dynamic) or [Variant](/reference/data-types/variant), which store `NULL` themselves, then `NULL` values are inserted as is, regardless of this setting.

This setting is applicable for most input formats.

For complex default expressions `input_format_defaults_for_omitted_fields` must be enabled too.

Possible values:

- 0 — Inserting `NULL` into a not nullable column causes an exception.
- 1 — `NULL` fields are initialized with default column values.
)", 0, \
        {"21.1", false, true, "Allow to insert NULL as default for input formats by default"}) \
    DECLARE(Bool, input_format_force_null_for_omitted_fields, false, R"(
Force initialize omitted fields with null values
)", 0, \
        {"24.5", false, false, "Disable type-defaults for omitted fields when needed"}) \
    DECLARE(Bool, input_format_arrow_case_insensitive_column_matching, false, R"(
Ignore case when matching Arrow columns with CH columns.
)", 0) \
    DECLARE(Int64, input_format_orc_row_batch_size, 100'000, R"(
Batch size when reading ORC stripes.
)", 0) \
    DECLARE(Bool, input_format_orc_case_insensitive_column_matching, false, R"(
Ignore case when matching ORC columns with CH columns.
)", 0) \
    DECLARE(Bool, input_format_parquet_case_insensitive_column_matching, false, R"(
Ignore case when matching Parquet columns with CH columns.
)", 0) \
    DECLARE(Bool, input_format_parquet_preserve_order, false, R"(
Avoid reordering rows when reading from Parquet files. Not recommended as row ordering is generally not guaranteed, and other parts of query pipeline may break it. Use `ORDER BY _row_number` instead.
)", 0, \
        {"23.5", true, false, "Allow Parquet reader to reorder rows for better parallelism."}) \
    DECLARE(Bool, input_format_parquet_filter_push_down, true, R"(
When reading Parquet files, skip whole row groups based on the WHERE/PREWHERE expressions and min/max statistics in the Parquet metadata.
)", 0) \
    DECLARE(Bool, input_format_parquet_skip_prewhere_for_matching_row_groups, true, R"(
When reading Parquet files, do not evaluate PREWHERE in the row groups where the min/max statistics in the Parquet metadata show that all rows pass it, and do not read the columns that only PREWHERE uses there. Not used when a row policy applies to the query. Requires `input_format_parquet_filter_push_down`.
)", 0, \
        {"26.12", true, true, "New setting."}) \
    DECLARE(Bool, input_format_parquet_bloom_filter_push_down, true, R"(
When reading Parquet files, skip whole row groups based on the WHERE expressions and bloom filter in the Parquet metadata.
)", 0, \
        {"25.5", false, true, "When reading Parquet files, skip whole row groups based on the WHERE/PREWHERE expressions and bloom filter in the Parquet metadata."}, \
        {"24.10", false, false, "When reading Parquet files, skip whole row groups based on the WHERE/PREWHERE expressions and bloom filter in the Parquet metadata."}) \
    DECLARE(UInt64, input_format_parquet_dictionary_filter_push_down, 1024 * 1024, R"(
When reading Parquet files (with reader v3), skip whole row groups based on the WHERE/PREWHERE expressions and the dictionary page contents, when all data pages of a column chunk are dictionary-encoded. The value is the maximum dictionary page size (in bytes) for which this optimization is applied; set to 0 to disable.

Since version 26.10, when bloom filters are also used (see `input_format_parquet_bloom_filter_push_down`), they are checked first. The dictionary filter then runs only on the row groups that the bloom filters did not rule out.
)", 0, \
        {"26.8", 0, 1024 * 1024, "New setting enabling Parquet row-group pruning based on dictionary page contents (reader v3). The value is the maximum dictionary page size in bytes for which the optimization applies; 0 (the previous behavior) disables it."}) \
    DECLARE(UInt64, input_format_parquet_footer_read_size, 0, R"(
Size (in bytes) of the initial tail read that fetches the Parquet footer (`FileMetaData`) when opening a file with reader v3. `0` (default) reads a 64 KiB tail when the file is read directly from the local filesystem or when the adaptive tail is already in the filesystem cache, and otherwise (object storage, URL, HDFS) sizes the read adaptively - 1% of the file size, clamped to `[128 KiB, 2 MiB]` - so it usually covers the whole footer in a single read even for wide files with hundreds of columns. Set a non-zero value to force a fixed initial read size instead of the adaptive one; this is useful for very high-latency object storage where reading a larger tail up front avoids a second round trip. The value is clamped to the file size.
)", 0, \
        {"26.10", 65536, 0, "New setting for the Parquet footer initial read size; 0 reads 64 KiB of a local file and sizes the read adaptively for other sources."}) \
    DECLARE(Bool, input_format_parquet_enable_json_parsing, true, R"(
When reading Parquet files, parse JSON columns as ClickHouse JSON Column.
)", 0, \
        {"25.6", false, true, "When reading Parquet files, parse JSON columns as ClickHouse JSON Column."}) \
    DECLARE(UInt64, input_format_parquet_memory_low_watermark, 2ul << 20, R"(
Schedule prefetches more aggressively if memory usage is below than threshold. Potentially useful e.g. if there are many small bloom filters to read over network.
)", 0, \
        {"25.8", 2ul << 20, 2ul << 20, "New setting"}) \
    DECLARE(UInt64, input_format_parquet_memory_high_watermark, 4ul << 30, R"(
Approximate memory limit for Parquet reader v3. Limits how many row groups or columns can be read in parallel. When reading multiple files in one query, the limit is on total memory usage across those files.
)", 0, \
        {"25.8", 4ul << 30, 4ul << 30, "New setting"}) \
    DECLARE(Bool, input_format_parquet_page_filter_push_down, true, R"(
Skip pages using min/max values from column index.
)", 0, \
        {"25.8", true, true, "New setting (no effect when input_format_parquet_use_native_reader_v3 is disabled)"}) \
    DECLARE(Bool, input_format_parquet_spatial_filter_push_down, true, R"(
When reading GeoParquet files, skip whole row groups and, together with `input_format_parquet_page_filter_push_down`, individual pages based on spatial predicates in the WHERE clause and the geometry bounding box statistics (`geospatial_statistics.bbox` or `covering.bbox` columns) in the Parquet metadata.
)", 0, \
        {"26.8", false, true, "New setting: skip GeoParquet row groups and pages based on spatial predicates and bounding box statistics"}) \
    DECLARE(Bool, input_format_parquet_use_offset_index, true, R"(
Minor tweak to how pages are read from parquet file when no page filtering is used.
)", 0, \
        {"25.8", true, true, "New setting (no effect when input_format_parquet_use_native_reader_v3 is disabled)"}) \
    DECLARE(Bool, input_format_parquet_verify_checksums, true, R"(
Verify page checksums when reading parquet files.
)", 0, \
        {"25.11", true, true, "New setting."}) \
    DECLARE(Bool, input_format_parquet_local_time_as_utc, true, R"(
Determines the data type used by schema inference for Parquet timestamps with isAdjustedToUTC=false. If true: DateTime64(..., 'UTC'), if false: DateTime64(...). Neither behavior is fully correct as ClickHouse doesn't have a data type for local wall-clock time. Counterintuitively, 'true' is probably the less incorrect option, because formatting the 'UTC' timestamp as String will produce representation of the correct local time.
)", 0, \
        {"25.11", false, true, "Use more appropriate type DateTime64(..., 'UTC') for parquet 'local time without timezone' type."}) \
    DECLARE(Bool, input_format_allow_seeks, true, R"(
Allow seeks (or range reads) while reading ORC, Parquet, and Arrow input formats.
When enabled and the source supports it (e.g. local file, S3, HTTP with range support and known size),
ClickHouse can read only the needed byte ranges and use less memory.
When disabled, or when the source does not support seeks (e.g. no file size, or stream not seekable),
some readers may fall back to loading the full file into memory.
Enabled by default.
)", 0) \
    DECLARE(Bool, input_format_orc_allow_missing_columns, true, R"(
Allow missing columns while reading ORC input formats
)", 0, \
        {"23.12", false, true, "Allow missing columns in ORC files by default"}) \
    DECLARE(Bool, input_format_orc_filter_push_down, true, R"(
When reading ORC files, skip whole stripes or row groups based on the WHERE/PREWHERE expressions, min/max statistics or bloom filter in the ORC metadata.
)", 0) \
    DECLARE(String, input_format_orc_reader_time_zone_name, "GMT", R"(
The time zone name for ORC row reader, the default ORC row reader's time zone is GMT.
)", 0, \
        {"24.7", "GMT", "GMT", "The time zone name for ORC row reader, the default ORC row reader's time zone is GMT."}) \
    DECLARE(Bool, input_format_orc_dictionary_as_low_cardinality, true, R"(
Treat ORC dictionary encoded columns as LowCardinality columns while reading ORC files.
)", 0, \
        {"24.10", false, true, "Treat ORC dictionary encoded columns as LowCardinality columns while reading ORC files"}) \
    DECLARE(Bool, input_format_vortex_filter_push_down, true, R"(
When reading Vortex files, push translatable parts of WHERE conditions on top-level integer, floating-point, string/binary, `Bool`, `Date`, `Date32` and `DateTime64` columns down into the scan, so that a selective query reads and decodes less data. Only the translated part of the condition is enforced inside the scan: a condition that is only partly translatable is widened to one that keeps at least every matching row, so rows that do not match can still be read and decoded. ClickHouse reapplies the full filter after the scan. The conditions of PREWHERE that translate exactly are applied only in the scan.
)", 0, \
        {"26.11", true, true, "New setting to push translatable parts of WHERE conditions on top-level integer, floating-point, string/binary, `Bool`, `Date`, `Date32` and `DateTime64` columns down into the Vortex format scan, which may reduce the rows decoded; a condition that is only partly translatable is widened to one that keeps at least every matching row, and ClickHouse reapplies the full filter after the scan."}) \
    DECLARE(Bool, input_format_vortex_preserve_order, false, R"(
Return the rows of a Vortex file in file order. By default the row splits of a file are decoded in parallel (see `max_parsing_threads`) and returned as soon as they are ready, so the row order is not guaranteed; with this setting a slow split holds back the ones after it. Not recommended as row ordering is generally not guaranteed, and other parts of the query pipeline may break it.
)", 0, \
        {"26.11", false, false, "New setting to return the rows of a Vortex file in file order; by default the file is decoded in parallel and the row order is not guaranteed."}) \
    DECLARE(NonZeroUInt64, input_format_vortex_max_block_size, DEFAULT_BLOCK_SIZE, R"(
The maximum number of rows in a block that the Vortex reader returns. The reader converts each split of the file into blocks of at most this many rows. If a column that the query reads has the type `IPv6`, `Int128`, `UInt128`, `Int256` or `UInt256`, also inside another type, each split is one block, because the reader decides from all values of a block if strings are the raw bytes of these types or text.
)", 0, \
        {"26.12", DEFAULT_BLOCK_SIZE, DEFAULT_BLOCK_SIZE, "New setting for the maximum number of rows in a block that the Vortex reader returns."}) \
    DECLARE(Bool, input_format_parquet_allow_missing_columns, true, R"(
Allow missing columns while reading Parquet input formats
)", 0, \
        {"23.12", false, true, "Allow missing columns in Parquet files by default"}) \
    DECLARE(UInt64, input_format_parquet_local_file_min_bytes_for_seek, 8192, R"(
Min bytes required for local read (file) to do seek, instead of read with ignore in Parquet input format
)", 0) \
    DECLARE(Bool, input_format_parquet_adaptive_remote_min_bytes_for_seek, true, R"(
Lets the Parquet reader skip gaps on S3 that cost more to read than a new request.

The reader measures the time to first byte and the transfer rate of its own S3 requests. Their product is the number of bytes that take as long to transfer as a new request takes to start. When it is below `remote_read_min_bytes_for_seek`, it is used instead as the longest gap that is read through, with a minimum of 64 KiB.

In that case the first read of a file's tail, which holds the footer, is also limited to this size. It is never cut below 128 KiB.
)", 0, \
        {"27.1", false, true, "New setting: lower the Parquet read coalescing gap on S3 to the measured cost of a request."}) \
    DECLARE(UInt64, input_format_parquet_filesystem_cache_min_bytes_for_seek, 8192, R"(
Min bytes required to do seek, instead of read with ignore, in Parquet input format (reader v3) for a file in object storage when everything the reader would read with this threshold is already in the filesystem cache. Every read from the cache has a fixed cost, so a shorter gap between the needed ranges is read from the cache instead of skipped. A value not lower than `remote_read_min_bytes_for_seek` skips gaps in such files as if they were not cached. Column chunks are split into pages by `input_format_parquet_filesystem_cache_min_column_chunk_bytes_for_page_read`.
)", 0, \
        {"26.12", 4 * 1024 * 1024, 8192, "New setting: the seek threshold of a Parquet file whose ranges are all in the filesystem cache; the value of `remote_read_min_bytes_for_seek` (4 MiB by default) reads such files as before."}) \
    DECLARE(UInt64, input_format_parquet_filesystem_cache_min_column_chunk_bytes_for_page_read, 4 * 1024 * 1024, R"(
Min length of a column chunk (or a bloom filter) that Parquet input format (reader v3) reads page by page (block by block) instead of in one piece, for a file in object storage whose ranges to read are all in the filesystem cache (see `input_format_parquet_filesystem_cache_min_bytes_for_seek`). Every read from the cache has a fixed cost, so a shorter chunk is read with one read instead of one read per row subgroup. A value not lower than `remote_read_min_bytes_for_seek` splits such files as if they were not cached.
)", 0, \
        {"26.12", 4 * 1024 * 1024, 4 * 1024 * 1024, "New setting: the length from which a column chunk of a Parquet file whose ranges are all in the filesystem cache is read page by page; the default, the same as the default of `remote_read_min_bytes_for_seek`, splits such files as before."}) \
    DECLARE(Bool, input_format_parquet_enable_row_group_prefetch, true, R"(
Enable row group prefetching during parquet parsing. Currently, only single-threaded parsing can prefetch.
)", 0, \
        {"24.10", false, true, "Enable row group prefetching during parquet parsing. Currently, only single-threaded parsing can prefetch."}) \
    DECLARE(Bool, input_format_arrow_allow_missing_columns, true, R"(
Allow missing columns while reading Arrow input formats
)", 0, \
        {"23.12", false, true, "Allow missing columns in Arrow files by default"}) \
    DECLARE(Char, input_format_hive_text_fields_delimiter, '\x01', R"(
Delimiter between fields in Hive Text File
)", 0) \
    DECLARE(Char, input_format_hive_text_collection_items_delimiter, '\x02', R"(
Delimiter between collection(array or map) items in Hive Text File
)", 0) \
    DECLARE(Char, input_format_hive_text_map_keys_delimiter, '\x03', R"(
Delimiter between a pair of map key/values in Hive Text File
)", 0) \
    DECLARE(Bool, input_format_hive_text_allow_variable_number_of_columns, true, R"(
Ignore extra columns in Hive Text input (if file has more columns than expected) and treat missing fields in Hive Text input as default values
)", 0, \
        {"24.4", false, true, "Ignore extra columns in Hive Text input (if file has more columns than expected) and treat missing fields in Hive Text input as default values."}) \
    DECLARE(Char, format_hive_text_rows_delimiter, '\n', R"(
Delimiter at the end of each row in the Hive Text output format
)", 0, \
        {"26.8", "\n", "\n", "New setting for the delimiter at the end of each row in the HiveText output format."}) \
    DECLARE(UInt64, input_format_msgpack_number_of_columns, 0, R"(
The number of columns in inserted MsgPack data. Used for automatic schema inference from data.
)", 0) \
    DECLARE(MsgPackUUIDRepresentation, output_format_msgpack_uuid_representation, FormatSettings::MsgPackUUIDRepresentation::EXT, R"(
The way how to output UUID in MsgPack format.
)", 0) \
    DECLARE(UInt64, input_format_max_rows_to_read_for_schema_inference, 25000, R"(
The maximum rows of data to read for automatic schema inference.
)", 0) \
    DECLARE(UInt64, input_format_max_bytes_to_read_for_schema_inference, 32 * 1024 * 1024, R"(
The maximum amount of data in bytes to read for automatic schema inference.
)", 0) \
    DECLARE(Bool, input_format_csv_use_best_effort_in_schema_inference, true, R"(
Use some tweaks and heuristics to infer schema in CSV format
)", 0) \
    DECLARE(Bool, input_format_csv_try_infer_numbers_from_strings, false, R"(
If enabled, during schema inference ClickHouse will try to infer numbers from string fields.
It can be useful if CSV data contains quoted UInt64 numbers.

Disabled by default.
)", 0) \
    DECLARE(Bool, input_format_csv_try_infer_strings_from_quoted_tuples, true, R"(
Interpret quoted tuples in the input data as a value of type String.
)", 0, \
        {"24.6", true, true, "A new way of how interpret tuples in CSV format was added."}, \
        {"24.3", true, true, "A new way of how interpret tuples in CSV format was added."}) \
    DECLARE(Bool, input_format_tsv_use_best_effort_in_schema_inference, true, R"(
Use some tweaks and heuristics to infer schema in TSV format
)", 0) \
    DECLARE(Bool, input_format_csv_detect_header, true, R"(
Automatically detect header with names and types in CSV format
)", 0, \
        {"23.1", false, true, "Detect header in CSV format by default"}) \
    DECLARE(Bool, input_format_csv_allow_whitespace_or_tab_as_delimiter, false, R"(
Allow to use spaces and tabs(\\t) as field delimiter in the CSV strings
)", 0) \
    DECLARE(Bool, input_format_csv_trim_whitespaces, true, R"(
Trims spaces and tabs (\\t) characters at the beginning and end in CSV strings
)", 0) \
    DECLARE(Bool, input_format_csv_use_default_on_bad_values, false, R"(
Allow to set default value to column when CSV field deserialization failed on bad value
)", 0) \
    DECLARE(Bool, input_format_csv_allow_variable_number_of_columns, false, R"(
Ignore extra columns in CSV input (if file has more columns than expected) and treat missing fields in CSV input as default values
)", 0) \
    DECLARE(Bool, input_format_tsv_allow_variable_number_of_columns, false, R"(
Ignore extra columns in TSV input (if file has more columns than expected) and treat missing fields in TSV input as default values
)", 0) \
    DECLARE(Bool, input_format_custom_allow_variable_number_of_columns, false, R"(
Ignore extra columns in CustomSeparated input (if file has more columns than expected) and treat missing fields in CustomSeparated input as default values
)", 0) \
    DECLARE(Bool, input_format_json_compact_allow_variable_number_of_columns, false, R"(
Allow variable number of columns in rows in JSONCompact/JSONCompactEachRow input formats.
Ignore extra columns in rows with more columns than expected and treat missing columns as default values.

Disabled by default.
)", 0) \
    DECLARE(Bool, input_format_tsv_detect_header, true, R"(
Automatically detect header with names and types in TSV format
)", 0, \
        {"23.1", false, true, "Detect header in TSV format by default"}) \
    DECLARE(Bool, input_format_custom_detect_header, true, R"(
Automatically detect header with names and types in CustomSeparated format
)", 0, \
        {"23.1", false, true, "Detect header in CustomSeparated format by default"}) \
    DECLARE(Bool, input_format_parquet_skip_columns_with_unsupported_types_in_schema_inference, false, R"(
Skip columns with unsupported types while schema inference for format Parquet
)", 0) \
    DECLARE(NonZeroUInt64, input_format_parquet_max_block_size, DEFAULT_BLOCK_SIZE, R"(
Max block size for parquet reader.
)", 0, \
        {"24.6", 8192, DEFAULT_BLOCK_SIZE, "Increase block size for parquet reader."}) \
    DECLARE(UInt64, input_format_parquet_prefer_block_bytes, DEFAULT_BLOCK_SIZE * 256, R"(
Average block bytes output by parquet reader
)", 0, \
        {"24.6", 0, DEFAULT_BLOCK_SIZE * 256, "Average block bytes output by parquet reader."}) \
    DECLARE(Bool, input_format_protobuf_skip_fields_with_unsupported_types_in_schema_inference, false, R"(
Skip fields with unsupported types while schema inference for format Protobuf
)", 0) \
    DECLARE(NonZeroUInt64, input_format_pcap_max_block_size, DEFAULT_BLOCK_SIZE, R"(
The maximum number of packets (rows) in one block produced by the `PCAP` input format.
)", 0, \
        {"26.12", DEFAULT_BLOCK_SIZE, DEFAULT_BLOCK_SIZE, "New setting: the maximum number of packets in one block produced by the `PCAP` input format."}) \
    DECLARE(UInt64, input_format_pcap_prefer_block_bytes, DEFAULT_BLOCK_SIZE * 256, R"(
The `PCAP` input format stops filling a block once the packet bytes it stores reach this amount, even if the block has fewer than `input_format_pcap_max_block_size` rows. The count includes the captured bytes of every packet when the `raw` column is read and the payload bytes copied into the `payload` column when it is read, so it bounds the string data of one block for captures with large packets. Reads of other columns only are not limited by bytes. 0 means no byte limit.
)", 0, \
        {"26.12", DEFAULT_BLOCK_SIZE * 256, DEFAULT_BLOCK_SIZE * 256, "New setting: the `PCAP` input format stops filling a block once the packet bytes it stores (`raw` and the copied `payload`) reach this amount."}) \
    DECLARE(Bool, input_format_mcap_allow_truncated_file, false, R"(
Read an `MCAP` file that is truncated, for example because the recording was interrupted. The `MCAPMetadata` input format returns `true` in the `is_truncated` column for such a file, `NULL` for its counts and times, and empty arrays. If the setting is disabled, such a file causes an exception.
)", 0, \
        {"27.1", false, false, "New setting: read an `MCAP` file that is truncated."}) \
    DECLARE(Bool, input_format_capn_proto_skip_fields_with_unsupported_types_in_schema_inference, false, R"(
Skip columns with unsupported types while schema inference for format CapnProto
)", 0) \
    DECLARE(Bool, input_format_orc_skip_columns_with_unsupported_types_in_schema_inference, false, R"(
Skip columns with unsupported types while schema inference for format ORC
)", 0) \
    DECLARE(Bool, input_format_arrow_skip_columns_with_unsupported_types_in_schema_inference, false, R"(
Skip columns with unsupported types while schema inference for format Arrow
)", 0) \
    DECLARE(String, column_names_for_schema_inference, "", R"(
The list of column names to use in schema inference for formats without column names. The format: 'column1,column2,column3,...'
)", 0) \
    DECLARE(String, schema_inference_hints, "", R"(
The list of column names and types to use as hints in schema inference.
For `Parquet`, `ORC`, `Arrow`, `ArrowStream`, `Avro` and `Native`, the types from the hints replace the types stored in the data.

Example:

Query:
```sql
desc format(JSONEachRow, '{"x" : 1, "y" : "String", "z" : "0.0.0.0" }') settings schema_inference_hints='x UInt8, z IPv4';
```

Result:
```sql
x   UInt8
y   Nullable(String)
z   IPv4
```

<Note>
If the `schema_inference_hints` is not formatted properly, or if there is a typo or a wrong datatype, etc... the whole schema_inference_hints will be ignored.
</Note>
)", 0) \
    DECLARE(SchemaInferenceMode, schema_inference_mode, "default", R"(
Mode of schema inference. 'default' - assume that all files have the same schema and schema can be inferred from any file, 'union' - files can have different schemas and the resulting schema should be a union of schemas of all files
)", 0) \
    DECLARE(UInt64Auto, schema_inference_make_columns_nullable, 3, R"(
Controls making inferred types `Nullable` in schema inference.
Possible values:
 * 0 - the inferred type will never be `Nullable` (use input_format_null_as_default to control what to do with null values in this case),
 * 1 - all inferred types will be `Nullable`,
 * 2 or `auto` - the inferred type will be `Nullable` only if the column contains `NULL` in a sample that is parsed during schema inference or file metadata contains information about column nullability,
 * 3 - the inferred type nullability will match file metadata if the format has it (e.g. Parquet), always Nullable otherwise (e.g. CSV).
)", 0, \
        {"25.10", 1, 3, "Take nullability information from Parquet/ORC/Arrow metadata by default, instead of making everything nullable."}) \
    DECLARE(Bool, schema_inference_make_json_columns_nullable, 0, R"(
Controls making inferred JSON types `Nullable` in schema inference.
If this setting is enabled together with schema_inference_make_columns_nullable, inferred JSON type will be `Nullable`.
)", 0, \
        {"25.2", false, false, "Allow to infer Nullable(JSON) during schema inference"}) \
    DECLARE(Bool, input_format_json_read_bools_as_numbers, true, R"(
Allow parsing bools as numbers in JSON input formats.

Enabled by default.
)", 0) \
    DECLARE(Bool, input_format_json_read_bools_as_strings, true, R"(
Allow parsing bools as strings in JSON input formats.

Enabled by default.
)", 0, \
        {"24.1", false, true, "Allow to read bools as strings in JSON formats by default"}) \
    DECLARE(Bool, input_format_json_try_infer_numbers_from_strings, false, R"(
If enabled, during schema inference ClickHouse will try to infer numbers from string fields.
It can be useful if JSON data contains quoted UInt64 numbers.

Disabled by default.
)", 0, \
        {"23.9", true, false, "Don't infer numbers from strings in JSON formats by default to prevent possible parsing errors"}) \
    DECLARE(Bool, input_format_json_validate_types_from_metadata, true, R"(
For JSON/JSONCompact/JSONColumnsWithMetadata input formats, if this setting is set to 1,
the types from metadata in input data will be compared with the types of the corresponding columns from the table.

Enabled by default.
)", 0) \
    DECLARE(Bool, input_format_json_read_numbers_as_strings, true, R"(
Allow parsing numbers as strings in JSON input formats.

Enabled by default.
)", 0, \
        {"23.9", false, true, "Allow to read numbers as strings in JSON formats by default"}) \
    DECLARE(Bool, input_format_json_read_objects_as_strings, true, R"(
Allow parsing JSON objects as strings in JSON input formats.

Example:

```sql
SET input_format_json_read_objects_as_strings = 1;
CREATE TABLE test (id UInt64, obj String, date Date) ENGINE=Memory();
INSERT INTO test FORMAT JSONEachRow {"id" : 1, "obj" : {"a" : 1, "b" : "Hello"}, "date" : "2020-01-01"};
SELECT * FROM test;
```

Result:

```
┌─id─┬─obj──────────────────────┬───────date─┐
│  1 │ {"a" : 1, "b" : "Hello"} │ 2020-01-01 │
└────┴──────────────────────────┴────────────┘
```

Enabled by default.
)", 0, \
        {"23.1", 0, 1, "Enable reading nested json objects as strings while object type is experimental"}) \
    DECLARE(Bool, input_format_json_read_arrays_as_strings, true, R"(
Allow parsing JSON arrays as strings in JSON input formats.

Example:

```sql
SET input_format_json_read_arrays_as_strings = 1;
SELECT arr, toTypeName(arr), JSONExtractArrayRaw(arr)[3] from format(JSONEachRow, 'arr String', '{"arr" : [1, "Hello", [1,2,3]]}');
```

Result:
```
┌─arr───────────────────┬─toTypeName(arr)─┬─arrayElement(JSONExtractArrayRaw(arr), 3)─┐
│ [1, "Hello", [1,2,3]] │ String          │ [1,2,3]                                   │
└───────────────────────┴─────────────────┴───────────────────────────────────────────┘
```

Enabled by default.
)", 0, \
        {"23.9", false, true, "Allow to read arrays as strings in JSON formats by default"}) \
    DECLARE(Bool, input_format_json_try_infer_named_tuples_from_objects, true, R"(
If enabled, during schema inference ClickHouse will try to infer named Tuple from JSON objects.
The resulting named Tuple will contain all elements from all corresponding JSON objects from sample data.

Example:

```sql
SET input_format_json_try_infer_named_tuples_from_objects = 1;
DESC format(JSONEachRow, '{"obj" : {"a" : 42, "b" : "Hello"}}, {"obj" : {"a" : 43, "c" : [1, 2, 3]}}, {"obj" : {"d" : {"e" : 42}}}')
```

Result:

```
┌─name─┬─type───────────────────────────────────────────────────────────────────────────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ obj  │ Tuple(a Nullable(Int64), b Nullable(String), c Array(Nullable(Int64)), d Tuple(e Nullable(Int64))) │              │                    │         │                  │                │
└──────┴────────────────────────────────────────────────────────────────────────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘
```

Enabled by default.
)", 0, \
        {"23.9", false, true, "Try to infer named Tuples from JSON objects by default"}) \
DECLARE(Bool, input_format_json_infer_array_of_dynamic_from_array_of_different_types, true, R"(
If enabled, during schema inference ClickHouse will use Array(Dynamic) type for JSON arrays with values of different data types.

Example:

```sql
SET input_format_json_infer_array_of_dynamic_from_array_of_different_types=1;
DESC format(JSONEachRow, '{"a" : [42, "hello", [1, 2, 3]]}');
```

```response
┌─name─┬─type───────────┐
│ a    │ Array(Dynamic) │
└──────┴────────────────┘
```

```sql
SET input_format_json_infer_array_of_dynamic_from_array_of_different_types=0;
DESC format(JSONEachRow, '{"a" : [42, "hello", [1, 2, 3]]}');
```

```response
┌─name─┬─type─────────────────────────────────────────────────────────────┐
│ a    │ Tuple(Nullable(Int64), Nullable(String), Array(Nullable(Int64))) │
└──────┴──────────────────────────────────────────────────────────────────┘
```

Enabled by default.
)", 0, \
        {"25.8", false, true, "Infer Array(Dynamic) for JSON arrays with different values types by default"}) \
    DECLARE(Bool, input_format_json_use_string_type_for_ambiguous_paths_in_named_tuples_inference_from_objects, false, R"(
Use String type instead of an exception in case of ambiguous paths in JSON objects during named tuples inference
)", 0, \
        {"24.3", false, false, "Allow to use String type for ambiguous paths during named tuple inference from JSON objects"}) \
    DECLARE(Bool, input_format_json_infer_incomplete_types_as_strings, true, R"(
Allow to use String type for JSON keys that contain only `Null`/`{}`/`[]` in data sample during schema inference.
In JSON formats any value can be read as String, and we can avoid errors like `Cannot determine type for column 'column_name' by first 25000 rows of data, most likely this column contains only Nulls or empty Arrays/Maps` during schema inference
by using String type for keys with unknown types.

Example:

```sql
SET input_format_json_infer_incomplete_types_as_strings = 1, input_format_json_try_infer_named_tuples_from_objects = 1;
DESCRIBE format(JSONEachRow, '{"obj" : {"a" : [1,2,3], "b" : "hello", "c" : null, "d" : {}, "e" : []}}');
SELECT * FROM format(JSONEachRow, '{"obj" : {"a" : [1,2,3], "b" : "hello", "c" : null, "d" : {}, "e" : []}}');
```

Result:
```
┌─name─┬─type───────────────────────────────────────────────────────────────────────────────────────────────────────────────────┬─default_type─┬─default_expression─┬─comment─┬─codec_expression─┬─ttl_expression─┐
│ obj  │ Tuple(a Array(Nullable(Int64)), b Nullable(String), c Nullable(String), d Nullable(String), e Array(Nullable(String))) │              │                    │         │                  │                │
└──────┴────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┴──────────────┴────────────────────┴─────────┴──────────────────┴────────────────┘

┌─obj────────────────────────────┐
│ ([1,2,3],'hello',NULL,'{}',[]) │
└────────────────────────────────┘
```

Enabled by default.
)", 0, \
        {"23.9", false, true, "Allow to infer incomplete types as Strings in JSON formats by default"}) \
    DECLARE(Bool, input_format_json_named_tuples_as_objects, true, R"(
Parse named tuple columns as JSON objects.

Enabled by default.
)", 0) \
    DECLARE(Bool, input_format_json_ignore_unknown_keys_in_named_tuple, true, R"(
Ignore unknown keys in json object for named tuples.

Enabled by default.
)", 0, \
        {"23.3", false, true, "Improve parsing JSON objects as named tuples"}) \
    DECLARE(Bool, input_format_json_defaults_for_missing_elements_in_named_tuple, true, R"(
Insert default values for missing elements in JSON object while parsing named tuple.
This setting works only when setting `input_format_json_named_tuples_as_objects` is enabled.

Enabled by default.
)", 0, \
        {"23.1", false, true, "Allow missing elements in JSON objects while reading named tuples by default"}) \
    DECLARE(Bool, input_format_json_throw_on_bad_escape_sequence, true, R"(
Throw an exception if JSON string contains bad escape sequence in JSON input formats. If disabled, bad escape sequences will remain as is in the data.

Enabled by default.
)", 0, \
        {"24.4", true, true, "Allow to save JSON strings with bad escape sequences"}) \
    DECLARE(Bool, input_format_json_ignore_unnecessary_fields, true, R"(
Ignore unnecessary fields and not parse them. Enabling this may not throw exceptions on json strings of invalid format or with duplicated fields. It has no effect when `input_format_skip_unknown_fields` is disabled.
)", 0, \
        {"24.4", false, true, "Ignore unnecessary fields and not parse them. Enabling this may not throw exceptions on json strings of invalid format or with duplicated fields"}) \
    DECLARE(Bool, input_format_try_infer_variants, false, R"(
If enabled, ClickHouse will try to infer type [`Variant`](/reference/data-types/variant) in schema inference for text formats when there is more than one possible type for column/array elements.

Possible values:

- 0 — Disabled.
- 1 — Enabled.
)", 0, \
        {"24.9", false, false, "Try to infer Variant type in text formats when there is more than one possible type for column/array elements"}) \
    DECLARE(Bool, type_json_skip_duplicated_paths, false, R"(
When enabled, during parsing JSON object into JSON type duplicated paths will be ignored and only the first one will be inserted instead of an exception
)", 0, \
        {"24.8", false, false, "Allow to skip duplicated paths during JSON parsing"}) \
    DECLARE(Bool, type_json_allow_duplicated_key_with_literal_and_nested_object, true, R"(
When enabled, JSONs like `{"a" : 42, "a" : {"b" : 42}}` where some key is duplicated but one of them is a nested object are allowed to be parsed.
)", 0, \
        {"26.3", false, true, "Allow duplicated paths in JSON type with literal and nested object by default"}, \
        {"26.1", false, false, "Add a new setting to allow duplicated paths in JSON type with literal and nested object"}) \
    DECLARE(Bool, type_json_use_partial_match_to_skip_paths_by_regexp, true, R"(
When enabled, during parsing JSON object into JSON type regular expressions specified using SKIP REGEXP will require partial match to skip a path. When disabled, full match will be required.
)", 0, \
        {"26.1", false, true, "Add new setting that allows to use partial match in regexp paths skip in JSON type parsing"}) \
    DECLARE(Bool, type_json_skip_duplicate_key_detection, false, R"(
When enabled, parsing a JSON object into the `JSON` type skips the per-object duplicate-key detection, which speeds up parsing of objects with many keys. Enable it only when objects are known to have unique keys. The guarantee is the user's: if a duplicated key is actually present, the value is not corrupted (paths that collide are still rejected or skipped as duplicates and the row is rolled back), but a duplicated key combining a literal and a nested object is no longer specially merged regardless of `type_json_allow_duplicated_key_with_literal_and_nested_object`.
)", 0, \
        {"26.11", false, false, "Add a setting to skip per-object duplicate-key detection when keys are known to be unique"}) \
    DECLARE(Bool, json_type_escape_dots_in_keys, false, R"(
When enabled, dots in JSON keys will be escaped during parsing: a dot is escaped as `%2E`, and a `%` followed by `2E` or `25` as `%25`. Both are unescaped when the JSON is formatted.
)", 0, \
        {"25.8", false, false, "Add new setting that allows to escape dots in JSON keys during JSON type parsing"}) \
    DECLARE(UInt64, input_format_json_max_depth, 1000, R"(
Maximum depth of a field in JSON. This is not a strict limit, it does not have to be applied precisely.
)", 0, \
        {"24.8", 1000000, 1000, "It was unlimited in previous versions, but that was unsafe."}) \
    DECLARE(UInt64, input_format_json_max_object_size, 512 * 1024 * 1024, R"(
Maximum allowed size of a single JSON object in bytes. Objects exceeding this limit are rejected as likely malformed. This protects against memory exhaustion when a malformed JSON document is parsed as a single object. The same limit is applied in both parallel and non-parallel parsing paths. Set to 0 to disable the check.
)", 0, \
        {"26.8", 512 * 1024 * 1024, 512 * 1024 * 1024, "New setting to limit the maximum size of a single JSON object in bytes"}) \
    DECLARE(Bool, input_format_json_empty_as_default, false, R"(
When enabled, replace empty input fields in JSON with default values. For complex default expressions `input_format_defaults_for_omitted_fields` must be enabled too.

Possible values:

+ 0 — Disable.
+ 1 — Enable.
)", 0, \
        {"24.9", false, false, "Added new setting to allow to treat empty fields in JSON input as default values."}) \
    DECLARE(Bool, type_json_skip_invalid_typed_paths, false, R"(
When enabled, fields with values that cannot be coerced to their declared type in JSON type columns with typed paths are skipped instead of throwing an error. Skipped fields are treated as missing and will use default/null values based on the typed path definition.

This setting only applies to JSON type columns (e.g., JSON(a Int64, b String)) where specific paths have declared types. It does not apply to regular JSON input formats like JSONEachRow when inserting into regular typed columns.

Possible values:

+ 0 — Disable (throw error on type mismatch).
+ 1 — Enable (skip field on type mismatch).
)", 0, \
        {"25.12", false, false, "Allow skipping typed paths that fail type coercion in JSON columns"}) \
    DECLARE(Bool, type_json_skip_null_typed_paths, false, R"(
When enabled, typed paths in JSON columns that have NULL values are treated as absent, matching the behavior of dynamic paths. This affects JSON serialization output, introspection functions like `JSONAllPaths`, `JSONHas`, `JSONExtractRaw`, `has`, and `empty`/`notEmpty` checks.

Possible values:

+ 0 — Disable (typed paths are always present, even with NULL values).
+ 1 — Enable (NULL typed paths are treated as absent).
)", 0, \
        {"26.9", false, false, "New setting to treat NULL values in typed JSON paths as absent"}) \
    DECLARE(UInt64Auto, max_dynamic_subcolumns_in_json_type_parsing, "auto", R"(
The maximum number of dynamic subcolumns that can be created in every column during parsing of JSON column.
It allows to control the number of dynamic subcolumns during parsing regardless of dynamic parameters specified in the data type.
)", 0, \
        {"26.1", "auto", "auto", "Add a new setting to limit number of dynamic subcolumns during JSON type parsing regardless the parameters specified in the data type"}) \
    DECLARE(Bool, input_format_try_infer_integers, true, R"(
If enabled, ClickHouse will try to infer integers instead of floats in schema inference for text formats. If all numbers in the column from input data are integers, the result type will be `Int64`, if at least one number is float, the result type will be `Float64`.

Enabled by default.
)", 0) \
    DECLARE(Bool, input_format_try_infer_dates, true, R"(
If enabled, ClickHouse will try to infer type `Date` from string fields in schema inference for text formats. If all fields from a column in input data were successfully parsed as dates, the result type will be `Date`, if at least one field was not parsed as date, the result type will be `String`.

Enabled by default.
)", 0) \
    DECLARE(Bool, input_format_try_infer_datetimes, true, R"(
If enabled, ClickHouse will try to infer type `DateTime64` from string fields in schema inference for text formats. If all fields from a column in input data were successfully parsed as datetimes, the result type will be `DateTime64`, if at least one field was not parsed as datetime, the result type will be `String`.

Enabled by default.
)", 0) \
    DECLARE(Bool, input_format_try_infer_datetimes_only_datetime64, false, R"(
When input_format_try_infer_datetimes is enabled, infer only DateTime64 but not DateTime types
)", 0, \
        {"24.8", true, false, "Allow to infer DateTime instead of DateTime64 in data formats"}) \
    DECLARE(Bool, input_format_try_infer_exponent_floats, false, R"(
Try to infer floats in exponential notation while schema inference in text formats (except JSON, where exponent numbers are always inferred)
)", 0, \
        {"24.2", true, false, "Don't infer floats in exponential notation by default"}) \
    DECLARE(UInt64, input_format_freeform_max_search_steps, 4096, R"(
The maximum number of steps of the search for the structure of a row in the `Freeform` format. The search branches on every field that several escaping rules read alike (for example, a word in a tab-separated row is read the same by the `Raw` and `Escaped` rules), so a wide row of strings has exponentially many candidate structures. When the search exceeds this number of steps, an exception is thrown instead of exhausting memory and time. 0 means unlimited.
)", 0, \
        {"26.10", 0, 4096, "New setting bounding the search for the structure of a `Freeform` row. The search was unbounded before and could exhaust memory on a wide row of strings; 0 restores that behavior."}) \
    DECLARE(Bool, output_format_markdown_escape_special_characters, false, R"(
When enabled, escape special characters in Markdown.

[Common Mark](https://spec.commonmark.org/0.30/#example-12) defines the following special characters that can be escaped by \:

```
! " # $ % & ' ( ) * + , - . / : ; < = > ? @ [ \ ] ^ _ ` { | } ~
```

Possible values:

+ 0 — Disable.
+ 1 — Enable.
)", 0) \
    DECLARE(Bool, input_format_protobuf_flatten_google_wrappers, false, R"(
Enable Google wrappers for regular non-nested columns, e.g. google.protobuf.StringValue 'str' for String column 'str'. For Nullable columns empty wrappers are recognized as defaults, and missing as nulls
)", 0) \
    DECLARE(Bool, output_format_protobuf_nullables_with_google_wrappers, false, R"(
When serializing Nullable columns with Google wrappers, serialize default values as empty wrappers. If turned off, default and null values are not serialized
)", 0) \
    DECLARE(UInt64, input_format_csv_skip_first_lines, 0, R"(
Skip specified number of lines at the beginning of data in CSV format
)", 0) \
    DECLARE(UInt64, input_format_tsv_skip_first_lines, 0, R"(
Skip specified number of lines at the beginning of data in TSV format
)", 0) \
    DECLARE(Bool, input_format_csv_skip_trailing_empty_lines, false, R"(
Skip trailing empty lines in CSV format
)", 0) \
    DECLARE(Bool, input_format_tsv_skip_trailing_empty_lines, false, R"(
Skip trailing empty lines in TSV format
)", 0) \
    DECLARE(Bool, input_format_custom_skip_trailing_empty_lines, false, R"(
Skip trailing empty lines in CustomSeparated format
)", 0) \
    DECLARE(Bool, input_format_tsv_crlf_end_of_line, false, R"(
If it is set true, file function will read TSV format with \\r\\n instead of \\n.
)", 0, \
        {"24.5", false, false, "Enables reading of CRLF line endings with TSV formats"}) \
    DECLARE(Bool, input_format_text_batch_parsing, true, R"(
Parse the data of the `CSV` and `TabSeparated` families of formats in batches of rows: the boundaries of all fields of the next several dozen rows are found first, and then the values are converted one column after another. It is faster than parsing one field after another. The parsed data and the errors do not depend on this setting.
)", 0, \
        {"27.1", false, true, "New setting. The data of the `CSV` and `TabSeparated` formats is parsed in batches of rows, which is faster."}) \
    \
    DECLARE(Bool, input_format_native_allow_types_conversion, true, R"(
Allow data types conversion in Native input format
)", 0, \
        {"23.3", false, true, "Allow types conversion in Native input format"}) \
    DECLARE(Bool, input_format_native_decode_types_in_binary_format, false, R"(
Read data types in binary format instead of type names in Native input format
)", 0, \
        {"24.7", false, false, "Added new setting to allow to read type names in binary format in Native output format"}) \
    DECLARE(UInt64, output_format_compression_level, 3, R"(
Default compression level if query output is compressed. The setting is applied when `SELECT` query has `INTO OUTFILE` or when writing to table functions `file`, `url`, `hdfs`, `s3`, or `azureBlobStorage`. In the HTTP interface, it is applied when the response body is compressed by the [compression](/reference/settings/session-settings/other#compression) setting or by a file extension in the URL path.

The setting is not applied to the HTTP compression of the response (the `Content-Encoding` chosen by the `Accept-Encoding` request header, see [enable_http_compression](/reference/settings/session-settings/enable#enable_http_compression)): its level for `gzip` and `deflate` is set by [http_zlib_compression_level](/reference/settings/session-settings/http#http_zlib_compression_level).

Possible values: from `1` to `22`
)", 0, \
        {"24.1", 3, 3, "Allow to change compression level in the query output"}) \
    DECLARE(UInt64, output_format_compression_zstd_window_log, 0, R"(
Can be used when the output compression method is `zstd`. If greater than `0`, this setting explicitly sets compression window size (power of `2`) and enables a long-range mode for zstd compression. This can help to achieve a better compression ratio.

Possible values: non-negative numbers. Note that if the value is too small or too big, `zstdlib` will throw an exception. Typical values are from `20` (window size = `1MB`) to `30` (window size = `1GB`).
)", 0, \
        {"24.1", 0, 0, "Allow to change zstd window log in the query output when zstd compression is used"}) \
    DECLARE(Bool, output_format_native_encode_types_in_binary_format, false, R"(
Write data types in binary format instead of type names in Native output format
)", 0, \
        {"24.7", false, false, "Added new setting to allow to write type names in binary format in Native output format"}) \
    DECLARE(Bool, output_format_native_write_json_as_string, false, R"(
Write data of [JSON](/reference/data-types/newjson) column as [String](/reference/data-types/string) column containing JSON strings instead of default native JSON serialization.
)", 0, \
        {"24.10", false, false, "Add new setting to allow write JSON column as single String column in Native format"}) \
    DECLARE(Bool, output_format_native_use_flattened_dynamic_and_json_serialization, false, R"(
Write data of [JSON](/reference/data-types/newjson) and [Dynamic](/reference/data-types/dynamic) columns in a flattened format (all types/paths as separate subcolumns).
)", 0, \
        {"25.6", false, false, "Add flattened Dynamic/JSON serializations to Native format"}) \
    DECLARE(Bool, output_format_native_write_header_for_empty_result, true, R"(
When a result has no rows, write one block with the names and types of its columns and no rows in the `Native` output format, so the reader still learns the structure of the result, as with the native protocol. If disabled, the output for such a result is empty.
)", 0, \
        {"27.1", false, true, "Write a block with the column names and types for a result without rows in the `Native` output format"}) \
    \
    DECLARE(DateTimeInputFormat, date_time_input_format, FormatSettings::DateTimeInputFormat::BestEffort, R"(
Allows choosing a parser of the text representation of date and time.

The setting does not apply to [date and time functions](/reference/functions/regular-functions/date-time-functions).

Possible values:

- `'best_effort'` — Enables extended parsing.

    ClickHouse can parse the basic `YYYY-MM-DD HH:MM:SS` format and all [ISO 8601](https://en.wikipedia.org/wiki/ISO_8601) date and time formats. For example, `'2018-06-08T01:02:03.000Z'`.

- `'best_effort_us'` — Similar to `best_effort` (see the difference in [parseDateTimeBestEffortUS](/reference/functions/regular-functions/type-conversion-functions#parseDateTimeBestEffortUS)

- `'basic'` — Use basic parser.

    ClickHouse can parse only the basic `YYYY-MM-DD HH:MM:SS` or `YYYY-MM-DD` format. For example, `2019-08-20 10:18:56` or `2019-08-20`.

See also:

- [DateTime data type.](/reference/data-types/datetime)
- [Functions for working with dates and times.](/reference/functions/regular-functions/date-time-functions)
)", 0, \
        {"26.5", "basic", "best_effort", "Better usability"}) \
    DECLARE(DateTimeOutputFormat, date_time_output_format, FormatSettings::DateTimeOutputFormat::Simple, R"(
Allows choosing different output formats of the text representation of date and time.

Possible values:

- `simple` - Simple output format.

    ClickHouse output date and time `YYYY-MM-DD hh:mm:ss` format. For example, `2019-08-20 10:18:56`. The calculation is performed according to the data type's time zone (if present) or server time zone.

- `iso` - ISO output format.

    ClickHouse output date and time in [ISO 8601](https://en.wikipedia.org/wiki/ISO_8601) `YYYY-MM-DDThh:mm:ssZ` format. For example, `2019-08-20T10:18:56Z`. Note that output is in UTC (`Z` means UTC).

- `unix_timestamp` - Unix timestamp output format.

    ClickHouse output date and time in [Unix timestamp](https://en.wikipedia.org/wiki/Unix_time) format. For example `1566285536`.

See also:

- [DateTime data type.](/reference/data-types/datetime)
- [Functions for working with dates and times.](/reference/functions/regular-functions/date-time-functions)
)", 0) \
    DECLARE(IntervalOutputFormat, interval_output_format, FormatSettings::IntervalOutputFormat::Numeric, R"(
Allows choosing different output formats of the text representation of interval types.

Possible values:

-   `kusto` - KQL-style output format.

    ClickHouse outputs intervals in [KQL format](https://learn.microsoft.com/en-us/dotnet/standard/base-types/standard-timespan-format-strings#the-constant-c-format-specifier). For example, `toIntervalDay(2)` would be formatted as `2.00:00:00`. Please note that for interval types of varying length (ie. `IntervalMonth` and `IntervalYear`) the average number of seconds per interval is taken into account.

-   `numeric` - Numeric output format.

    ClickHouse outputs intervals as their underlying numeric representation. For example, `toIntervalDay(2)` would be formatted as `2`.

See also:

-   [Interval](/reference/data-types/special-data-types/interval)
)", 0) \
    \
    DECLARE(Bool, date_time_64_output_format_cut_trailing_zeros_align_to_groups_of_thousands, false, R"(
Dynamically trim the trailing zeros of `DateTime64` values, rounding the output scale up to the next
multiple of three that keeps every significant digit: [0, 3, 6, 9]. An all-zero fraction is dropped.)", 0, \
        {"24.10", false, false, "Dynamically trim the trailing zeros of datetime64 values to adjust the output scale to (0, 3, 6), corresponding to 'seconds', 'milliseconds', and 'microseconds'."}) \
    DECLARE(Bool, input_format_read_datetime_number_as_raw_value, false, R"(
Read a bare unquoted integer for a `DateTime`/`DateTime64` column as the raw underlying value — seconds for
`DateTime`, ticks at the column precision for `DateTime64` — instead of a Unix timestamp in seconds.

Disabled by default: an unquoted number is a Unix timestamp in seconds (with optional sub-second precision),
consistent with the `Values` format, `CAST` and `toDateTime64`. Enable it (or `SET compatibility = '26.7'`) to
restore the behavior of versions up to and including 26.7, where a bare unquoted integer fed to a `DateTime64`
column was interpreted as the raw scaled value (ticks). The legacy path accepts only such a bare integer:
with the setting enabled, a number with a fractional or exponent part is rejected by the row input paths
(as before 26.8), while in `JSONExtract` and the typed `JSON` type a fractional number is still read as
seconds for `DateTime64` and rejected for `DateTime` (also as before 26.8). In the `Values` format itself,
a number the streaming parser rejects then falls back to SQL expression evaluation and is read as seconds,
both before 26.8 and with this setting enabled — so the `Values` behavior for a fractional number is the
same in every configuration.

This setting governs only the `JSON`, `Values`/`Quoted` and `JSONExtract`/typed `JSON` paths (the `Quoted` path
covers every format parsing fields with the `Quoted` escaping rule: `Values`, `MySQLDump`, and
`Template`/`CustomSeparated`/`Regexp` configured with `Quoted` field escaping). The tab-separated, CSV and other
escaped/whole-text formats are unaffected: there a large unquoted `DateTime64` number is still read as ticks.
)", 0, \
        {"26.8", true, false, "From 26.8, an unquoted number for a `DateTime`/`DateTime64` column in the `JSON` and `Values`/`Quoted` paths (and in `JSONExtract` and typed `JSON`) is a Unix timestamp in seconds, consistent with the `Values` format, `CAST` and `toDateTime64`. Set this to `true` (or `SET compatibility = '26.7'`) to restore the pre-26.8 behavior, where a bare unquoted integer fed to a `DateTime64` column was read as the raw scaled value (ticks). The tab-separated, CSV and other escaped/whole-text formats are not governed by this setting."}) \
    DECLARE(Bool, input_format_ipv4_default_on_conversion_error, false, R"(
Deserialization of IPv4 will use default values instead of throwing exception on conversion error.

Disabled by default.
)", 0) \
    DECLARE(Bool, input_format_ipv6_default_on_conversion_error, false, R"(
Deserialization of IPV6 will use default values instead of throwing exception on conversion error.

Disabled by default.
)", 0) \
    DECLARE(Bool, check_conversion_from_numbers_to_enum, true, R"(
Throw an exception during Numbers to Enum conversion if the value does not exist in Enum.

Possible values:

- 0 — Disabled.
- 1 — Enabled.

**Example**

```text
CREATE TABLE tab (
  val Enum('first' = 1, 'second' = 2, 'third' = 3)
) ENGINE = Memory;

INSERT INTO tab SETTINGS check_conversion_from_numbers_to_enum = 1 VALUES (4); -- returns an error
```
)", 0, \
        {"26.1", false, true, "New setting"}) \
    DECLARE(String, bool_true_representation, "true", R"(
Text to represent true bool value in TSV/CSV/Vertical/Pretty formats.
)", 0) \
    DECLARE(String, bool_false_representation, "false", R"(
Text to represent false bool value in TSV/CSV/Vertical/Pretty formats.
)", 0) \
    \
    DECLARE(Bool, allow_special_bool_values_inside_variant, false, R"(
Allows to parse Bool values inside Variant type from special text bool values like "on", "off", "enable", "disable", etc.
)", 0, \
        {"25.4", true, false, "Don't allow special bool values during Variant type parsing"}) \
    \
    DECLARE(Bool, input_format_values_interpret_expressions, true, R"(
For Values format: if the field could not be parsed by streaming parser, run SQL parser and try to interpret it as SQL expression.
)", 0) \
    DECLARE(Bool, input_format_values_deduce_templates_of_expressions, true, R"(
For Values format: if the field could not be parsed by streaming parser, run SQL parser, deduce template of the SQL expression, try to parse all rows using template and then interpret expression for all rows.
)", 0) \
    DECLARE(Bool, input_format_values_accurate_types_of_literals, true, R"(
For Values format: when parsing and interpreting expressions using template, check actual type of literal to avoid possible overflow and precision issues.
)", 0) \
    DECLARE(Bool, input_format_avro_allow_missing_fields, false, R"(
For Avro/AvroConfluent format: when field is not found in schema use default value instead of error
)", 0) \
    /** This setting is obsolete and do nothing, left for compatibility reasons. */ \
    DECLARE(Bool, input_format_avro_null_as_default, false, R"(
For Avro/AvroConfluent format: insert default in case of null and non Nullable column
)", 0) \
    DECLARE(UInt64, format_binary_max_string_size, 1_GiB, R"(
The maximum allowed size for String in RowBinary format. It prevents allocating large amount of memory in case of corrupted data. 0 means there is no limit
)", 0, \
        {"22.12", 0, 1_GiB, "Prevent allocating large amount of memory"}) \
    DECLARE(UInt64, format_binary_max_array_size, 1_GiB, R"(
The maximum allowed size for Array in RowBinary format. It prevents allocating large amount of memory in case of corrupted data. 0 means there is no limit
)", 0) \
    DECLARE(UInt64, input_format_binary_max_type_complexity, 1000, R"(
Max type nodes when decoding binary types (not depth, but total count). `Map(String, UInt32)` = 3 nodes. Parameters of `AggregateFunction` types count as one node per value, including nested ones. Protects against malicious inputs. 0 = unlimited.
)", 0, \
        {"26.1", 0, 1000, "Add a new setting to control max number of type nodes when decoding binary types. Protects against malicious inputs."}) \
    DECLARE(UInt64, format_binary_max_object_size, 100000, R"(
The maximum allowed number of paths in a single Object for JSON type RowBinary format. It prevents allocating large amount of memory in case of corrupted data. 0 means there is no limit
)", 0, \
        {"25.12", 100000, 100000, "New setting that limits the maximum size of object during JSON type binary deserialization"}) \
    DECLARE(Bool, input_format_binary_decode_types_in_binary_format, false, R"(
Read data types in binary format instead of type names in RowBinaryWithNamesAndTypes input format
)", 0, \
        {"24.7", false, false, "Added new setting to allow to read type names in binary format in RowBinaryWithNamesAndTypes input format"}) \
    DECLARE(Bool, output_format_binary_encode_types_in_binary_format, false, R"(
Write data types in binary format instead of type names in RowBinaryWithNamesAndTypes output format
)", 0, \
        {"24.7", false, false, "Added new setting to allow to write type names in binary format in RowBinaryWithNamesAndTypes output format"}) \
    DECLARE(URI, format_avro_schema_registry_url, "", R"(
For AvroConfluent format: Confluent Schema Registry URL.
)", 0) \
    DECLARE(NonZeroUInt64, format_avro_schema_registry_connection_timeout, 1, R"(
For AvroConfluent format: connection timeout in seconds for the Confluent Schema Registry HTTP client. Used by both schema fetch and schema registration. Must be greater than 0; a value of 600 (10 minutes) or more is reduced to 599.
)", 0, \
        {"26.5", 1, 1, "New setting to control the connection timeout (in seconds) for the Confluent Schema Registry HTTP client used by AvroConfluent format."}) \
    DECLARE(NonZeroUInt64, format_avro_schema_registry_send_timeout, 1, R"(
For AvroConfluent format: send timeout in seconds for the Confluent Schema Registry HTTP client. Used by both schema fetch and schema registration. Must be greater than 0; a value of 600 (10 minutes) or more is reduced to 599.
)", 0, \
        {"26.5", 1, 1, "New setting to control the send timeout (in seconds) for the Confluent Schema Registry HTTP client used by AvroConfluent format."}) \
    DECLARE(NonZeroUInt64, format_avro_schema_registry_receive_timeout, 1, R"(
For AvroConfluent format: receive timeout in seconds for the Confluent Schema Registry HTTP client. Used by both schema fetch and schema registration. Must be greater than 0; a value of 600 (10 minutes) or more is reduced to 599.
)", 0, \
        {"26.5", 1, 1, "New setting to control the receive timeout (in seconds) for the Confluent Schema Registry HTTP client used by AvroConfluent format."}) \
    DECLARE(UInt64, format_avro_schema_registry_max_retries, 5, R"(
For AvroConfluent format: maximum number of retries for transient failures when communicating with the Confluent Schema Registry (transport timeouts, connection refused, DNS errors, HTTP 5xx/408/429). Set to 0 to disable retries. A value above 20 is reduced to 20. Schema validation errors (HTTP 409, malformed Avro JSON) are not retried.
)", 0, \
        {"26.6", 0, 5, "New setting controlling the maximum number of retries for transient failures (transport timeouts, connection refused, DNS errors, HTTP 5xx/408/429) when communicating with the Confluent Schema Registry. Set to 0 to disable retries. Previous behavior (no retries) is preserved by `compatibility = '26.5'`."}) \
    DECLARE(NonZeroUInt64, format_avro_schema_registry_retry_initial_backoff_ms, 100, R"(
For AvroConfluent format: initial backoff in milliseconds before retrying a failed Confluent Schema Registry request. The backoff doubles on each subsequent retry, capped at 10 seconds. Must be greater than 0; a value above 60000 is reduced to 60000.
)", 0, \
        {"26.6", 100, 100, "New setting controlling the initial backoff (in milliseconds) before retrying a failed Confluent Schema Registry request. The backoff doubles on each retry, capped at 10 seconds. Has no effect when `format_avro_schema_registry_max_retries = 0` (the pre-26.6 behavior restored by `compatibility = '26.5'`)."}) \
    DECLARE(Bool, input_format_binary_read_json_as_string, false, R"(
Read values of [JSON](/reference/data-types/newjson) data type as JSON [String](/reference/data-types/string) values in RowBinary input format.
)", 0, \
        {"24.10", false, false, "Add new setting to read values of JSON type as JSON string in RowBinary input format"}) \
    DECLARE(Bool, output_format_binary_write_json_as_string, false, R"(
Write values of [JSON](/reference/data-types/newjson) data type as JSON [String](/reference/data-types/string) values in RowBinary output format.
)", 0, \
        {"24.10", false, false, "Add new setting to write values of JSON type as JSON string in RowBinary output format"}) \
    \
    DECLARE(Bool, output_format_json_quote_64bit_integers, false, R"(
Controls quoting of 64-bit or bigger [integers](/reference/data-types/int-uint) (like `UInt64` or `Int128`) when they are output in a [JSON](/reference/formats/JSON/JSON) format.
Such integers are output without quotes by default. Enabling this setting encloses them in quotes, which is compatible with most JavaScript implementations.

Possible values:

- 0 — Integers are output without quotes.
- 1 — Integers are enclosed in quotes.
)", 0, \
        {"25.8", true, false, "Disable quoting of the 64 bit integers in JSON by default"}) \
    DECLARE(Bool, output_format_json_quote_denormals, false, R"str(
Enables `+nan`, `-nan`, `+inf`, `-inf` outputs in [JSON](/reference/formats/JSON/JSON) output format.

Possible values:

- 0 — Disabled.
- 1 — Enabled.

**Example**

Consider the following table `account_orders`:

```text
┌─id─┬─name───┬─duration─┬─period─┬─area─┐
│  1 │ Andrew │       20 │      0 │  400 │
│  2 │ John   │       40 │      0 │    0 │
│  3 │ Bob    │       15 │      0 │ -100 │
└────┴────────┴──────────┴────────┴──────┘
```

When `output_format_json_quote_denormals = 0`, the query returns `null` values in output:

```sql
SELECT area/period FROM account_orders FORMAT JSON;
```

```json
{
        "meta":
        [
                {
                        "name": "divide(area, period)",
                        "type": "Float64"
                }
        ],

        "data":
        [
                {
                        "divide(area, period)": null
                },
                {
                        "divide(area, period)": null
                },
                {
                        "divide(area, period)": null
                }
        ],

        "rows": 3,

        "statistics":
        {
                "elapsed": 0.003648093,
                "rows_read": 3,
                "bytes_read": 24
        }
}
```

When `output_format_json_quote_denormals = 1`, the query returns:

```json
{
        "meta":
        [
                {
                        "name": "divide(area, period)",
                        "type": "Float64"
                }
        ],

        "data":
        [
                {
                        "divide(area, period)": "inf"
                },
                {
                        "divide(area, period)": "-nan"
                },
                {
                        "divide(area, period)": "-inf"
                }
        ],

        "rows": 3,

        "statistics":
        {
                "elapsed": 0.000070241,
                "rows_read": 3,
                "bytes_read": 24
        }
}
```
)str", 0) \
    DECLARE(Bool, output_format_json_quote_decimals, false, R"(
Controls quoting of decimals in JSON output formats.

Disabled by default.
)", 0) \
    DECLARE(Bool, output_format_json_quote_64bit_floats, false, R"(
Controls quoting of 64-bit [floats](/reference/data-types/float) when they are output in JSON* formats.

Disabled by default.
)", 0) \
    \
    DECLARE(Bool, output_format_json_escape_forward_slashes, true, R"(
Controls escaping forward slashes for string outputs in JSON output format. This is intended for compatibility with JavaScript. Don't confuse with backslashes that are always escaped.

Enabled by default.
)", 0) \
    DECLARE(Bool, output_format_json_named_tuples_as_objects, true, R"(
Serialize named tuple columns as JSON objects.

Enabled by default.
)", 0, \
        {"22.6", false, true, "Allow to serialize named tuples as JSON objects in JSON formats by default"}) \
    DECLARE(Bool, output_format_json_skip_null_value_in_named_tuples, false, R"(
Skip key value pairs with null value when serialize named tuple columns as JSON objects. It is only valid when output_format_json_named_tuples_as_objects is true.
)", 0) \
    DECLARE(Bool, output_format_json_array_of_rows, false, R"(
Enables the ability to output all rows as a JSON array in the [JSONEachRow](/reference/formats/JSON/JSONEachRow) format.

Possible values:

- 1 — ClickHouse outputs all rows as an array, each row in the `JSONEachRow` format.
- 0 — ClickHouse outputs each row separately in the `JSONEachRow` format.

**Example of a query with the enabled setting**

Query:

```sql
SET output_format_json_array_of_rows = 1;
SELECT number FROM numbers(3) FORMAT JSONEachRow;
```

Result:

```text
[
{"number":"0"},
{"number":"1"},
{"number":"2"}
]
```

**Example of a query with the disabled setting**

Query:

```sql
SET output_format_json_array_of_rows = 0;
SELECT number FROM numbers(3) FORMAT JSONEachRow;
```

Result:

```text
{"number":"0"}
{"number":"1"}
{"number":"2"}
```
)", 0) \
    DECLARE(Bool, output_format_json_validate_utf8, false, R"(
Controls validation of UTF-8 sequences in JSON output formats, doesn't impact formats JSON/JSONCompact/JSONColumnsWithMetadata, they always validate UTF-8.

Disabled by default.
)", 0) \
    DECLARE(Bool, output_format_json_pretty_print, true, R"(
This setting determines how nested structures such as Tuples, Maps, and Arrays are displayed within the `data` array when using the JSON output format.

For example, instead of output:

```json
"data":
[
  {
    "tuple": {"a":1,"b":2,"c":3},
    "array": [1,2,3],
    "map": {"a":1,"b":2,"c":3}
  }
],
```

The output will be formatted as:

```json
"data":
[
    {
        "tuple": {
            "a": 1,
            "b": 2,
            "c": 3
        },
        "array": [
            1,
            2,
            3
        ],
        "map": {
            "a": 1,
            "b": 2,
            "c": 3
        }
    }
],
```

Enabled by default.
)", 0, \
        {"25.1", false, true, "Print values in a pretty format in JSON output format by default"}) \
    DECLARE(Bool, output_format_json_map_as_array_of_tuples, false, R"(
Serialize maps columns as JSON arrays of tuples.

Disabled by default.
)", 0, \
        {"25.7", false, false, "New setting"}) \
    DECLARE(Bool, input_format_json_map_as_array_of_tuples, false, R"(
Deserialize maps columns as JSON arrays of tuples.

Disabled by default.
)", 0, \
        {"25.7", false, false, "New setting"}) \
    \
    DECLARE(String, format_json_object_each_row_column_for_object_name, "", R"(
The name of column that will be used for storing/writing object names in [JSONObjectEachRow](/reference/formats/JSON/JSONObjectEachRow) format.
Column type should be String. If value is empty, default names `row_{i}`will be used for object names.
)", 0) \
    \
    DECLARE(UInt64, output_format_pretty_max_rows, 1000, R"(
Rows limit for Pretty formats.
)", 0, \
        {"25.2", 10000, 1000, "It is better for usability - less amount to scroll."}) \
    DECLARE(UInt64, output_format_pretty_max_column_pad_width, 250, R"(
Maximum width to pad all values in a column in Pretty formats.
)", 0) \
    DECLARE(UInt64, output_format_pretty_max_column_name_width_cut_to, 24, R"(
If the column name is too long, cut it to this length.
The column will be cut if it is longer than `output_format_pretty_max_column_name_width_cut_to` plus `output_format_pretty_max_column_name_width_min_chars_to_cut`.
)", 0, \
        {"25.1", 0, 24, "A new setting"}) \
    DECLARE(UInt64, output_format_pretty_max_column_name_width_min_chars_to_cut, 4, R"(
Minimum characters to cut if the column name is too long.
The column will be cut if it is longer than `output_format_pretty_max_column_name_width_cut_to` plus `output_format_pretty_max_column_name_width_min_chars_to_cut`.
)", 0, \
        {"25.1", 0, 4, "A new setting"}) \
    DECLARE(UInt64, output_format_pretty_max_value_width, 10000, R"(
Maximum width of value to display in Pretty formats. If greater - it will be cut.
The value 0 means - never cut.
)", 0) \
    DECLARE(UInt64, output_format_pretty_max_value_width_apply_for_single_value, false, R"(
Only cut values (see the `output_format_pretty_max_value_width` setting) when it is not a single value in a block. Otherwise output it entirely, which is useful for the `SHOW CREATE TABLE` query.
)", 0, \
        {"24.3", true, false, "Single values in Pretty formats won't be cut."}) \
DECLARE(UInt64, output_format_pretty_squash_consecutive_ms, 50, R"(
Wait for the next block for up to specified number of milliseconds and squash it to the previous before writing.
This avoids frequent output of too small blocks, but still allows to display data in a streaming fashion.
)", 0, \
        {"25.1", 0, 50, "Add new setting"}) \
DECLARE(UInt64, output_format_pretty_squash_max_wait_ms, 1000, R"(
Output the pending block in pretty formats if more than the specified number of milliseconds has passed since the previous output.
)", 0, \
        {"25.1", 0, 1000, "Add new setting"}) \
    DECLARE(UInt64Auto, output_format_pretty_color, "auto", R"(
Use ANSI escape sequences in Pretty formats and in the `unicode` output of the `Chart` format. 0 - disabled, 1 - enabled, 'auto' - enabled if a terminal. The heatmaps of the `Chart` format need a terminal with 24-bit colors.
)", 0, \
        {"24.1", true, "auto", "Setting is changed to allow also for auto value, disabling ANSI escapes if output is not a tty"}) \
    DECLARE(UInt64Auto, output_format_pretty_glue_chunks, "auto", R"(
If the data rendered in Pretty formats arrived in multiple chunks, even after a delay, but the next chunk has the same column widths as the previous, use ANSI escape sequences to move back to the previous line and overwrite the footer of the previous chunk to continue it with the data of the new chunk. This makes the result more visually pleasant.

0 - disabled, 1 - enabled, 'auto' - enabled if a terminal.
)", 0, \
        {"25.5", "0", "auto", "A new setting to make Pretty formats prettier."}) \
    DECLARE(String, output_format_pretty_grid_charset, "UTF-8", R"(
Charset for printing grid borders. Available charsets: ASCII, UTF-8 (default). It is also the charset of the `unicode` output of the [`Chart`](/reference/formats/Chart) format: with `ASCII`, a chart is drawn with ASCII characters only.

In interactive mode, `clickhouse-client` automatically switches to `ASCII` when the terminal does not support UTF-8 (as determined by the `LC_ALL`, `LC_CTYPE` and `LANG` environment variables), unless this setting is specified explicitly.
)", 0) \
    DECLARE(UInt64, output_format_pretty_display_footer_column_names, true, R"(
Display column names in the footer if there are many table rows.

Possible values:

- 0 — No column names are displayed in the footer.
- 1 — Column names are displayed in the footer if row count is greater than or equal to the threshold value set by [output_format_pretty_display_footer_column_names_min_rows](#output_format_pretty_display_footer_column_names_min_rows) (50 by default).

**Example**

Query:

```sql
SELECT *, toTypeName(*) FROM (SELECT * FROM system.numbers LIMIT 1000);
```

Result:

```response
      ┌─number─┬─toTypeName(number)─┐
   1. │      0 │ UInt64             │
   2. │      1 │ UInt64             │
   3. │      2 │ UInt64             │
   ...
 999. │    998 │ UInt64             │
1000. │    999 │ UInt64             │
      └─number─┴─toTypeName(number)─┘
```
)", 0, \
        {"24.6", 0, 1, "Add a setting to display column names in the footer if there are many rows. Threshold value is controlled by output_format_pretty_display_footer_column_names_min_rows."}) \
    DECLARE(UInt64, output_format_pretty_display_footer_column_names_min_rows, 50, R"(
Sets the minimum number of rows for which a footer with column names will be displayed if setting [output_format_pretty_display_footer_column_names](#output_format_pretty_display_footer_column_names) is enabled.
)", 0, \
        {"24.6", 0, 50, "Add a setting to control the threshold value for setting output_format_pretty_display_footer_column_names_min_rows. Default 50."}) \
    DECLARE(UInt64, output_format_parquet_row_group_size, 1000000, R"(
Target row group size in rows.
)", 0) \
    DECLARE(UInt64, output_format_parquet_row_group_size_bytes, 512 * 1024 * 1024, R"(
Target row group size in bytes, before compression.
)", 0) \
    DECLARE(Bool, output_format_parquet_string_as_string, true, R"(
Use Parquet String type instead of Binary for String columns.
)", 0, \
        {"24.3", false, true, "ClickHouse allows arbitrary binary data in the String data type, which is typically UTF-8. Parquet/ORC/Arrow Strings only support UTF-8. That's why you can choose which Arrow's data type to use for the ClickHouse String data type - String or Binary. While Binary would be more correct and compatible, using String by default will correspond to user expectations in most cases."}) \
    DECLARE(Bool, output_format_parquet_fixed_string_as_fixed_byte_array, true, R"(
Use Parquet FIXED_LEN_BYTE_ARRAY type instead of Binary for FixedString columns.
)", 0, \
        {"23.2", false, true, "Use Parquet FIXED_LENGTH_BYTE_ARRAY type for FixedString by default"}) \
    DECLARE(Bool, output_format_parquet_wide_integer_as_decimal, false, R"(
Write `Int128`, `UInt128`, `Int256`, and `UInt256` values as standards-compliant Parquet `DECIMAL` values in big-endian byte order. The default keeps the legacy unannotated little-endian `FIXED_LEN_BYTE_ARRAY` representation for compatibility with older ClickHouse versions. The decimal representation enables interoperable numeric statistics, but some Parquet readers do not support precisions above 38 or 76.
)", 0, \
        {"26.8", false, false, "New setting to write `Int128`, `UInt128`, `Int256`, and `UInt256` values as standard Parquet `DECIMAL` values. The previous value keeps the legacy little-endian `FIXED_LEN_BYTE_ARRAY` representation."}) \
    DECLARE(ParquetCompression, output_format_parquet_compression_method, "zstd", R"(
Compression method for Parquet output format. Supported codecs: snappy, lz4, brotli, zstd, gzip, none (uncompressed)
)", 0, \
        {"24.3", "lz4", "zstd", "Parquet/ORC/Arrow support many compression methods, including lz4 and zstd. ClickHouse supports each and every compression method. Some inferior tools, such as 'duckdb', lack support for the faster `lz4` compression method, that's why we set zstd by default."}, \
        {"23.3", "snappy", "lz4", "Use lz4 compression in Parquet output format by default"}) \
    DECLARE(Bool, output_format_parquet_parallel_encoding, true, R"(
Do Parquet encoding in multiple threads.
)", 0) \
    DECLARE(UInt64, output_format_parquet_data_page_size, 1024 * 1024, R"(
Target page size in bytes, before compression.
)", 0) \
    DECLARE(UInt64, output_format_parquet_data_page_row_limit, 20000, R"(
Maximum number of rows in a data page, checked every [output_format_parquet_batch_size](#output_format_parquet_batch_size) values; a page also ends at [output_format_parquet_data_page_size](#output_format_parquet_data_page_size). Without it a column that compresses well, such as a sorted one, fits a whole row group in one page, and the page index cannot skip any part of it. 0 means no limit.
)", 0, \
        {"26.11", 0, 20000, "New setting: end a Parquet data page after 20000 rows, as parquet-mr and Arrow do, so the page index can skip parts of columns that compress well."}) \
    DECLARE(NonZeroUInt64, output_format_parquet_batch_size, 1024, R"(
Check page size every this many rows. Consider decreasing if you have columns with average values size above a few KBs.
)", 0) \
    DECLARE(Bool, output_format_parquet_write_page_index, true, R"(
Write column index and offset index (i.e. statistics about each data page, which may be used for filter pushdown on read) into parquet files.
)", 0, \
        {"24.7", false, true, "Add a possibility to write page index into parquet files."}) \
    DECLARE(Bool, output_format_parquet_write_bloom_filter, true, R"(
Write bloom filters in parquet files.
)", 0, \
        {"25.2", false, true, "Added support for writing Parquet bloom filters."}) \
    DECLARE(Double, output_format_parquet_bloom_filter_bits_per_value, 10.5, R"(
Approximate number of bits to use for each distinct value in parquet bloom filters. Estimated false positive rates:
  *  6   bits - 10%
  * 10.5 bits -  1%
  * 16.9 bits -  0.1%
  * 26.4 bits -  0.01%
  * 41   bits -  0.001%
)", 0, \
        {"25.2", 10.5, 10.5, "New setting."}) \
    DECLARE(UInt64, output_format_parquet_bloom_filter_flush_threshold_bytes, 128 * 1024 * 1024, R"(
Where in the parquet file to place the bloom filters. Bloom filters will be written in groups of approximately this size. In particular:
  * if 0, each row group's bloom filters are written immediately after the row group,
  * if greater than the total size of all bloom filters, bloom filters for all row groups will be accumulated in memory, then written together near the end of the file,
  * otherwise, bloom filters will be accumulated in memory and written out whenever their total size goes above this value.
)", 0, \
        {"25.2", 128 * 1024 * 1024, 128 * 1024 * 1024, "New setting."}) \
    DECLARE(Bool, output_format_parquet_datetime_as_uint32, false, R"(
Write DateTime values as raw unix timestamp (read back as UInt32), instead of converting to milliseconds (read back as DateTime64(3)).
)", 0, \
        {"24.12", true, false, "Write DateTime as DateTime64(3) instead of UInt32 (these are the two Parquet types closest to DateTime)."}) \
    DECLARE(Bool, output_format_parquet_date_as_uint16, false, R"(
Write Date values as plain 16-bit numbers (read back as UInt16), instead of converting to a 32-bit parquet DATE type (read back as Date32).
)", 0, \
        {"25.8", false, false, "Added a compatibility setting for a minor compatibility-breaking change introduced back in 24.12."}, \
        {"24.12", true, false, "Write Date as Date32 instead of plain UInt16 (these are the two Parquet types closest to Date)."}) \
    DECLARE(UInt64, output_format_parquet_max_dictionary_size, 1024 * 1024, R"(
If dictionary size grows bigger than this many bytes, switch to encoding without dictionary. Set to 0 to disable dictionary encoding.
)", 0, \
        {"25.8", 1024 * 1024, 1024 * 1024, "New setting"}) \
    DECLARE(Bool, output_format_parquet_enum_as_byte_array, true, R"(
Write enum using parquet physical type: BYTE_ARRAY and logical type: ENUM
)", 0, \
        {"25.8", false, true, "Enable writing Enum as byte array in Parquet by default"}, \
        {"25.7", false, false, "Write enum using parquet physical type: BYTE_ARRAY and logical type: ENUM"}) \
    DECLARE(Bool, output_format_parquet_write_checksums, true, R"(
Put crc32 checksums in parquet page headers.
)", 0, \
        {"25.11", false, true, "New setting."}) \
    DECLARE(Bool, output_format_parquet_use_alp_encoding, false, R"(
Encode `Float32` and `Float64` columns (Parquet `FLOAT` and `DOUBLE`) with the `ALP` (Adaptive Lossless floating-Point) encoding. `ALP` is lossless and compresses decimal-like floating-point data (prices, measurements, coordinates) much better than `PLAIN`. Such columns are written without a dictionary, and a page for which `ALP` would be bigger than `PLAIN` is written with `PLAIN`. The encoding was added to the Parquet format recently, so not every Parquet reader supports it yet: enable it only if the files are read by readers that do.
)", 0, \
        {"26.11", false, false, "New setting."}) \
    DECLARE(Bool, output_format_parquet_use_data_page_v2, false, R"(
Write Parquet data pages as `DataPageV2` instead of `DataPage` (V1). `DataPageV2` stores the repetition and definition levels uncompressed, so that readers can get nulls and array sizes without decompressing the values, records the numbers of rows and nulls in the page header, and starts pages at row boundaries. Some Parquet readers do not support `DataPageV2`.
)", 0, \
        {"26.12", false, false, "New setting."}) \
    DECLARE(String, output_format_avro_codec, "", R"(
Compression codec used for output. Possible values: 'null', 'deflate', 'snappy', 'zstd', 'bzip2', 'xz'.
)", 0) \
    DECLARE(UInt64, output_format_avro_sync_interval, 16 * 1024, R"(
Sync interval in bytes.
)", 0) \
    DECLARE(String, output_format_avro_string_column_pattern, "", R"(
For Avro format: regexp of String columns to select as AVRO string.
)", 0) \
    DECLARE(UInt64, output_format_avro_rows_in_file, 1, R"(
Max rows in a file (if permitted by storage)
)", 0) \
    DECLARE(String, output_format_avro_confluent_subject, "", R"(
For AvroConfluent output format: the subject name under which the schema is registered in the Confluent Schema Registry. Required when writing AvroConfluent output.
)", 0, \
        {"26.5", "", "", "New setting to specify the subject name for schema registration in Confluent Schema Registry when writing AvroConfluent output."}) \
    DECLARE(Bool, output_format_tsv_crlf_end_of_line, false, R"(
If it is set true, end of line in TSV format will be \\r\\n instead of \\n.
)", 0) \
    DECLARE(String, format_csv_null_representation, "\\N", R"(
Custom NULL representation in CSV format
)", 0) \
    DECLARE(String, format_tsv_null_representation, "\\N", R"(
Custom NULL representation in TSV format
)", 0) \
    DECLARE(Bool, output_format_decimal_trailing_zeros, false, R"(
Output trailing zeros when printing Decimal values. E.g. 1.230000 instead of 1.23.

Disabled by default.
)", 0, \
        {"21.9", true, false, "Do not output trailing zeros in text representation of Decimal types by default for better looking output"}) \
    DECLARE(Bool, output_format_always_write_decimal_point_in_float_and_decimal, false, R"(
Always print a decimal point for floating-point and Decimal numbers in text formats, even when the value is a whole number. For example, output `1.` instead of `1`.

Disabled by default.
)", 0, \
        {"26.6", false, false, "New setting to always print a decimal point for floating-point and Decimal numbers in text formats, even when the value is a whole number."}) \
    DECLARE(UInt64, output_format_float_precision, 0, R"(
When non-zero, format floating-point output (`Float32`, `Float64`, `BFloat16`) with at most this many digits after the decimal point (trailing zeros are removed).
When 0 (the default), use the shortest round-trip representation.

Values too large for fixed notation, and values whose magnitude is so small that rounding to the requested precision would lose all significant digits (the mantissa would become `±0`), are emitted in scientific notation instead. In these fallback cases the mantissa may carry more than the requested number of fractional digits.

Valid range: 0 to 100.
)", 0, \
        {"26.6", 0, 0, "A new setting to control decimal digits in float output"}) \
    DECLARE(Bool, output_format_trim_fixed_string, false, R"(
Trim trailing null bytes from FixedString values in text output formats. E.g. `toFixedString('John', 8)` is printed as `John` instead of `John\0\0\0\0`.
)", 0, \
        {"26.3", false, false, "New setting to trim trailing zero bytes from FixedString values in text output formats"}) \
    DECLARE(UInt64, input_format_allow_errors_num, 0, R"(
Sets the maximum number of acceptable errors when reading from text formats (CSV, TSV, etc.).

The default value is 0.

Always pair it with `input_format_allow_errors_ratio`.

If an error occurred while reading rows but the error counter is still less than `input_format_allow_errors_num`, ClickHouse ignores the row and moves on to the next one.

If both `input_format_allow_errors_num` and `input_format_allow_errors_ratio` are exceeded, ClickHouse throws an exception.
)", 0) \
    DECLARE(Float, input_format_allow_errors_ratio, 0, R"(
Sets the maximum percentage of errors allowed when reading from text formats (CSV, TSV, etc.).
The percentage of errors is set as a floating-point number between 0 and 1.

The default value is 0.

Always pair it with `input_format_allow_errors_num`.

If an error occurred while reading rows but the error counter is still less than `input_format_allow_errors_ratio`, ClickHouse ignores the row and moves on to the next one.

If both `input_format_allow_errors_num` and `input_format_allow_errors_ratio` are exceeded, ClickHouse throws an exception.
)", 0) \
    DECLARE(String, input_format_record_errors_file_path, "", R"(
Path of the file used to record errors while reading text formats (CSV, TSV).

On the server, the file must be inside the `user_files` directory, and a relative path is resolved against it.

Since version 26.12, a query that writes the file requires the `WRITE ON FILE` grant and is refused in readonly mode
(`readonly` above 0, which every HTTP GET request implies), as for `rename_files_after_processing`.

The server also refuses it where the data is read without a user, for example:

- streaming engines (`Kafka`, `RabbitMQ`, `NATS`, `Pulsar`, `FileLog`) consuming in the background;
- the sources of dictionaries;
- queries replayed by `ON CLUSTER`.

To keep the records a streaming engine cannot parse, remove this setting and set the engine's error handling mode to `stream`:

- `kafka_handle_error_mode` for `Kafka`;
- `rabbitmq_handle_error_mode` for `RabbitMQ`;
- `nats_handle_error_mode` for `NATS`;
- `pulsar_handle_error_mode` for `Pulsar`;
- `handle_error_mode` for `FileLog`.
)", 0) \
    DECLARE(Bool, input_format_netcdf_fill_value_as_null, false, R"(
Read the values that are equal to the `_FillValue` or `missing_value` attribute of a variable of a `NetCDF` file as `NULL`, making the column [Nullable](/reference/data-types/nullable).

These attributes are how the [CF conventions](https://cfconventions.org/) mark the data that is missing, such as the sea surface temperature over land. An attribute is used only when it has the same type as the variable.

The `_FillValue` attribute must be a single value: a file where it holds several values throws an exception. The `missing_value` attribute may hold several values, and each of them is read as `NULL`. A `char` variable that is read as a String column, because its last dimension is taken as the length of the strings, is the exception to both rules: each of its attributes is one string, of any length, which is compared with the strings of the column after its trailing zero bytes are removed. A `char` variable that is read as one character per row follows the rules of the other types, so its `_FillValue` must be a single character.

When disabled (default), the attributes are ignored: the column has the type of the variable, not `Nullable`, and a value that is equal to an attribute is read as an ordinary value of the column - a number for a numeric variable and a string for a `char` variable.
)", 0, \
        {"27.1", false, false, "New setting that makes the NetCDF format read the values equal to the `_FillValue` or `missing_value` attribute of a variable as NULL"}) \
    DECLARE(Bool, input_format_netcdf_add_dimension_columns, false, R"(
Add a column with the index along every axis of the row space of a `NetCDF` file that has no coordinate variable.

A coordinate variable is a variable with the name of a dimension that is one-dimensional over it, which is the usual way a file stores the values along a dimension. It already becomes a column, so no column with the index is added for its axis. A variable that merely shares the name of a dimension is not a coordinate variable. Without this setting, there is no way to tell which point of the grid a row belongs to along an axis that has no coordinate variable.

Whether a variable is one-dimensional is judged after the trailing string-length dimension of a `char` variable is taken as the length of the strings, so a variable of string labels such as `char station(station, nchar)` is a coordinate variable too: it is read as one string per index of the dimension, which are the values along the axis. When the last dimension of such a variable stays in the row space (see the description of the `NetCDF` format), the variable is two-dimensional and the column with the index is added.

A variable may use the same dimension more than once, as in `correlation(instrument, instrument)`, and every use is then an axis of the row space of its own. A coordinate variable provides the values only along the first use of its dimension, so every other use gets a column with the index even when the file has a coordinate variable for that dimension.

A column with the index has the name of its dimension when no variable and no other added column has it. Otherwise, the suffix `_index` is appended to the name of the dimension, and then `_index_2`, `_index_3` and so on, until the name is free. For example, the variables `instrument(instrument)` and `correlation(instrument, instrument)` give the column `instrument_index` for the second axis, and a variable `triple(t, t, t)` in a file without a variable `t` gives the columns `t`, `t_index` and `t_index_2`.

The columns are added before the columns of the variables and have the type [UInt64](/reference/data-types/int-uint).
)", 0, \
        {"27.1", false, false, "New setting that makes the NetCDF format add a column with the index along every dimension that has no coordinate variable of the same name"}) \
    DECLARE(Bool, input_format_netcdf_allow_missing_columns, true, R"(
Allow reading a `NetCDF` file that has no variable for some of the requested columns. Such columns are filled with the default values of their types.

This is what makes a schema inferred with `schema_inference_mode = 'union'` readable: it has the variables of all the files, and a file may lack some of them. When disabled, a requested column without a variable throws an exception.
)", 0, \
        {"27.1", true, true, "New setting that allows missing columns in NetCDF files"}) \
    DECLARE(GeoJSONUnsupportedGeometryHandling, input_format_geojson_unsupported_geometry_handling, FormatSettings::UnsupportedGeometryHandling::Throw, R"(
Controls what happens when a valid `GeoJSON` geometry that cannot be represented in the type of the `geometry` column must be stored in it while reading `GeoJSON` input.

The `Geometry` type represents every `GeoJSON` geometry type, so the setting has no effect for it. It applies to a `GeometryCollection` when the `geometry` column is a `Variant` of geo types written explicitly without the `GeometryCollection` alternative.

Possible values:
- `'throw'` (default) — throw an exception.
- `'null'` — insert a `NULL` value for the `geometry` column and continue parsing.

This applies only when the `geometry` column is materialized. When it is not a requested output column, such a geometry is validated for well-formedness but does not trigger the handling.
)", 0, \
        {"26.6", "throw", "throw", "New setting that controls handling of GeoJSON geometry types that cannot be represented in the Geometry type (such as GeometryCollection)"}) \
    DECLARE(Bool, format_geojson_validate_geometry, true, R"(
Controls whether the `GeoJSON` format enforces RFC 7946 geometry validity, in both directions.

When enabled (default), a geometry that violates the GeoJSON shape rules is rejected: a `LineString` (or a line of a `MultiLineString`) with fewer than two points; a `Polygon` or `MultiPolygon` ring with fewer than four points or whose first and last points differ (an unclosed ring); or an empty `MultiLineString`, `Polygon`, or `MultiPolygon`. This applies both when reading (such a document is rejected) and when writing (such a ClickHouse value is rejected instead of producing a document the input format would reject).

When disabled, these shape rules are not enforced: such geometries are read as-is and written as-is, so degenerate geometries round-trip, but a written document may not be valid GeoJSON.

The validation is structural only: it checks point counts and ring closure. It does not inspect the geometric correctness of a shape — ring orientation (the right-hand rule / winding order) is not enforced, and structurally valid but geometrically degenerate geometries are accepted, such as a zero-area polygon, a self-intersecting ring, or a polygon whose holes lie outside its outer ring. Non-finite coordinates (`NaN`, `Inf`) are always rejected regardless of this setting, because they cannot be represented as JSON numbers.
)", 0, \
        {"26.7", true, true, "New setting that controls whether the GeoJSON format enforces RFC 7946 geometry validity (minimum points per line and ring, ring closure, non-empty multi-geometries) when reading and writing"}) \
    DECLARE(String, errors_output_format, "CSV", R"(
Method to write Errors to text output.
)", 0) \
    \
    DECLARE(String, format_schema_source, "file", R"(
Define the source of `format_schema`.
Possible values:
- 'file' (default): The `format_schema` is the name of a schema file located in the `format_schemas` directory.
- 'string': The `format_schema` is the literal content of the schema.
- 'query': The `format_schema` is a query to retrieve the schema.
When `format_schema_source` is set to 'query', the following conditions apply:
- The query must return exactly one value: a single row with a single string column.
- The result of the query is treated as the schema content.
- This result is cached locally in the `format_schemas` directory.
- You can clear the local cache using the command: `SYSTEM DROP FORMAT SCHEMA CACHE FOR Files`.
- Once cached, identical queries from the same user are not executed to fetch the schema again until the cache is explicitly cleared
- In addition to local cache files, Protobuf messages are also cached in memory. Even after clearing the local cache files, the in-memory cache must be cleared using `SYSTEM DROP FORMAT SCHEMA CACHE [FOR Protobuf]` to fully refresh the schema.
- Run the query `SYSTEM DROP FORMAT SCHEMA CACHE` to clear the cache for both cache files and Protobuf messages schemas at once.
- The query is executed on behalf of the user running it, so it is subject to that user's access rights, and its cached result is reused only for the same user. It cannot be executed where there is no user: in a background task, such as a streaming engine consumer, or when `INSERT` data is parsed on the client side. Use `format_schema_source` set to `file` or `string` there.
- A table of a streaming engine, such as `Kafka` or `S3Queue`, can name the user its background consumer runs the query as, with [`DEFINER = user SQL SECURITY DEFINER`](/reference/engines/table-engines/integrations/kafka#sql-security).
)", 0, \
        {"25.6", "file", "file", "New setting"}) \
    DECLARE(String, format_schema, "", R"(
This parameter is useful when you are using formats that require a schema definition, such as [Cap'n Proto](https://capnproto.org/) or [Protobuf](https://developers.google.com/protocol-buffers/). The value depends on the format.
)", 0) \
    DECLARE(String, format_schema_message_name, "", R"(
Define the name of the required message in the schema defined in `format_schema`.
To maintain compatibility with the legacy format_schema format (`file_name:message_name`):
- If `format_schema_message_name` is not specified, the message name is inferred from the `message_name` part of the legacy `format_schema` value.
- If `format_schema_message_name` is specified while using the legacy format, an error will be raised.
)", 0, \
        {"25.6", "", "", "New setting"}) \
    DECLARE(String, format_template_resultset, "", R"(
Path to file which contains format string for result set (for Template format)
)", 0) \
    DECLARE(String, format_template_row, "", R"(
Path to file which contains format string for rows (for Template format)
)", 0) \
    DECLARE(String, format_template_row_format, "", R"(
Format string for rows (for Template format)
)", 0, \
        {"24.2", "", "", "Template row format string can be set directly in query"}) \
    DECLARE(String, format_template_resultset_format, "", R"(
Format string for result set (for Template format)
)", 0, \
        {"24.2", "", "", "Template result set format string can be set in query"}) \
    DECLARE(String, format_template_rows_between_delimiter, "\n", R"(
Delimiter between rows (for Template format)
)", 0) \
    \
    DECLARE(EscapingRule, format_custom_escaping_rule, "Escaped", R"(
Field escaping rule (for CustomSeparated format)
)", 0) \
    DECLARE(String, format_custom_field_delimiter, "\t", R"(
Delimiter between fields (for CustomSeparated format)
)", 0) \
    DECLARE(String, format_custom_row_before_delimiter, "", R"(
Delimiter before field of the first column (for CustomSeparated format)
)", 0) \
    DECLARE(String, format_custom_row_after_delimiter, "\n", R"(
Delimiter after field of the last column (for CustomSeparated format)
)", 0) \
    DECLARE(String, format_custom_row_between_delimiter, "", R"(
Delimiter between rows (for CustomSeparated format)
)", 0) \
    DECLARE(String, format_custom_result_before_delimiter, "", R"(
Prefix before result set (for CustomSeparated format)
)", 0) \
    DECLARE(String, format_custom_result_after_delimiter, "", R"(
Suffix after result set (for CustomSeparated format)
)", 0) \
    \
    DECLARE(String, format_regexp, "", R"(
Regular expression (for Regexp format)
)", 0) \
    DECLARE(EscapingRule, format_regexp_escaping_rule, "Raw", R"(
Specifies how each capture group produced by `format_regexp` is parsed into its target column type. Use `Raw` (default) for unescaped text, `Escaped` for TSV-style escaping, `Quoted` for Values-style quoted fields, `CSV` for CSV fields, or `JSON` for JSON values. This setting applies after the regular expression matches a row; it does not change the regular expression itself.
)", 0, \
        {"20.10", "Escaped", "Raw", "Use Raw as default escaping rule for Regexp format to male the behaviour more like to what users expect"}) \
    DECLARE(Bool, format_regexp_skip_unmatched, false, R"(
Skip lines unmatched by regular expression (for Regexp format)
)", 0) \
    DECLARE(Bool, output_format_write_statistics, true, R"(
Write statistics about read rows, bytes, time elapsed in suitable output formats.

Enabled by default
)", 0) \
    DECLARE(Bool, output_format_write_utf8_bom, false, R"(
Write the UTF-8 byte order mark (the bytes `EF BB BF`) once, at the start of the output of a text format.

Microsoft Excel needs it to show non-ASCII characters of a CSV file correctly.

If a client writes the results of several queries to the same stream, every result starts with the mark.

The setting has no effect on:

- Binary formats, `RawBLOB` and `Null`.
- Data appended to a non-empty file.
- The results of the functions `formatRow`, `formatRowNoNewline` and `groupFormat`.
- Messages of `Kafka` and the other message queue engines.
- Data sent to executable and WebAssembly functions, to HTTP dictionaries and to MySQL.
- `COPY ... TO` over the PostgreSQL protocol.

RFC 8259 does not allow the mark in JSON sent over a network, so some parsers reject such JSON.

ClickHouse skips the mark when it reads most text formats. The exceptions are:

- `CSV`, `TabSeparated`, `TabSeparatedRaw` and `CustomSeparated` without a header, if the header detection is disabled, and the structure is not specified or the first column is a `String`.
- `JSONCompactEachRow` and `JSONCompactStringsEachRow` without a header, if the structure is not specified or the first column is a `String`.
- `GeoJSON`, `JSONColumns`, `JSONCompactColumns`, `JSONObjectEachRow`, `LineAsString` and `Template`.

This setting is available since version 27.1.
)", 0, \
        {"27.1", false, false, "New setting to write the UTF-8 byte order mark at the start of the output of text formats."}) \
    DECLARE(Bool, output_format_pretty_row_numbers, true, R"(
Add row numbers before each row for pretty output format
)", 0, \
        {"24.3", false, true, "It is better for usability."}) \
    DECLARE(Bool, output_format_pretty_use_nbsp_for_padding, false, R"(
If enabled, padding in `Pretty` output formats is rendered with `U+00A0` instead of an ASCII space.
The output remains visually identical in monospace, but the padding survives tools that compress or trim runs of regular spaces.
Only takes effect when `output_format_pretty_grid_charset` is `UTF-8`.
)", 0, \
        {"26.6", false, false, "New setting. When enabled, padding in `Pretty` output is rendered with `U+00A0` so it survives copy-paste through tools that compress runs of regular spaces."}) \
    DECLARE(Bool, output_format_pretty_highlight_digit_groups, true, R"(
If enabled and if output is a terminal, highlight every digit corresponding to the number of thousands, millions, etc. with underline.
)", 0, \
        {"24.3", false, true, "If enabled and if output is a terminal, highlight every digit corresponding to the number of thousands, millions, etc. with underline."}) \
    DECLARE(UInt64, output_format_pretty_single_large_number_tip_threshold, 1'000'000, R"(
Print a readable number tip on the right side of the table if the block consists of a single number which exceeds this value (except 0)
)", 0, \
        {"24.2", 0, 1'000'000, "Print a readable number tip on the right side of the table if the block consists of a single number which exceeds this value (except 0)"}) \
    DECLARE(Bool, output_format_pretty_highlight_trailing_spaces, true, R"(
If enabled and if output is a terminal, highlight trailing spaces with a gray color and underline.
)", 0, \
        {"25.1", false, true, "A new setting."}) \
    DECLARE(Bool, output_format_pretty_display_control_characters, true, R"(
If enabled, the `Vertical` and `Pretty*` output formats show the control characters in the values and in the column names as visible symbols. Otherwise, a terminal would swallow or interpret these raw bytes.

- The C0 controls (such as NUL, SOH, CR and `ESC`) and DEL are shown as Unicode "Control Pictures", such as ␀, ␁, ␍, ␛ and ␡.
- The C1 controls (U+0080 to U+009F) and the bytes that are not valid UTF-8 are shown as U+FFFD (�).

There are three exceptions:

- `TAB` is printed as is. It advances to the next tab stop.
- A line feed in a value is printed as is, so that a multi-line value stays easy to read and copy-paste. A line feed in a column name is replaced, because a name is rendered on a single line.
- A complete SGR sequence (`ESC [`, then digits, `;` or `:`, then `m`) is printed as is. It only sets the colors and the style of the text, which is what visualizations use. Any other `ESC` is replaced, and the bytes after it are printed as text. So the data cannot move the cursor, clear the screen or switch the terminal to another mode.

Since version 26.12, `ESC` (except in an SGR sequence), the C1 controls and the bytes that are not valid UTF-8 are replaced as well. Before, they were printed as is.
)", 0, \
        {"26.10", false, true, "New setting to display non-printable control characters as Unicode \"Control Pictures\" in the `Vertical` and `Pretty*` output formats."}) \
    DECLARE(Bool, output_format_pretty_multiline_fields, true, R"(
If enabled, Pretty formats will render multi-line fields inside table cell, so the table's outline will be preserved.
If not, they will be rendered as is, potentially deforming the table (one upside of keeping it off is that copy-pasting multi-line values will be easier).
)", 0, \
        {"25.1", false, true, "A new setting"}) \
    DECLARE(Bool, output_format_pretty_fallback_to_vertical, true, R"(
If enabled, and the table is wide but short, the Pretty format will output it as the Vertical format does.
See `output_format_pretty_fallback_to_vertical_max_rows_per_chunk` and `output_format_pretty_fallback_to_vertical_min_table_width` for detailed tuning of this behavior.
)", 0, \
        {"25.1", false, true, "A new setting"}) \
    DECLARE(UInt64, output_format_pretty_fallback_to_vertical_max_rows_per_chunk, 10, R"(
The fallback to Vertical format (see `output_format_pretty_fallback_to_vertical`) will be activated only if the number of records in a chunk is not more than the specified value.
)", 0, \
        {"25.1", 0, 10, "A new setting"}) \
    DECLARE(UInt64, output_format_pretty_fallback_to_vertical_min_table_width, 250, R"(
The fallback to Vertical format (see `output_format_pretty_fallback_to_vertical`) will be activated only if the sum of lengths of columns in a table is at least the specified value, or if at least one value contains a newline character.
)", 0, \
        {"25.1", 0, 250, "A new setting"}) \
    DECLARE(UInt64, output_format_pretty_fallback_to_vertical_min_columns, 5, R"(
The fallback to Vertical format (see `output_format_pretty_fallback_to_vertical`) will be activated only if the number of columns is greater than the specified value.
)", 0, \
        {"25.1", 0, 5, "A new setting"}) \
    DECLARE(Bool, output_format_pretty_named_tuples_as_json, true, R"(
        Controls whether named tuples in Pretty format are output as pretty-printed JSON objects.

This applies where a named tuple is rendered inside a single cell. A named tuple that is a column of the result is displayed split into subcolumns instead if `output_format_pretty_named_tuples_as_subcolumns` is enabled.
)", 0, \
        {"25.12", false, true, "New setting to control whether named tuples in Pretty format are output as JSON objects"}) \
    DECLARE(Bool, output_format_pretty_named_tuples_as_subcolumns, true, R"(
Display named Tuple columns in Pretty formats split into subcolumns, with the names of the elements in additional header lines. For example, `SELECT 'hello' AS x, (1 AS a, 'world' AS b) AS t` is displayed as:

```
   ┌─x─────┬─t─────────┐
   ├───────┼─a─┬─b─────┤
1. │ hello │ 1 │ world │
   └───────┴───┴───────┘
```

Nested named tuples add one header line per level of nesting. The setting applies only to columns of the result whose type is a bare named `Tuple`: a named tuple nested inside another type (e.g. inside an `Array`, or inside a `Nullable` allowed by `enable_nullable_tuple_type`) or hidden behind a custom type name is rendered inside a single cell, according to `output_format_pretty_named_tuples_as_json`. In particular, a `Nullable(Tuple(...))` column keeps the single-cell rendering, so a `NULL` tuple stays distinguishable from a tuple of `NULL` elements.
)", 0, \
        {"26.10", false, true, "New setting to display named Tuple columns in Pretty formats split into subcolumns, with the names of the elements in additional header lines."}) \
    DECLARE(Bool, insert_distributed_one_random_shard, false, R"(
Enables or disables random shard insertion into a [Distributed](/reference/engines/table-engines/special/distributed) table when there is no distributed key.

By default, when inserting data into a `Distributed` table with more than one shard, the ClickHouse server will reject any insertion request if there is no distributed key. When `insert_distributed_one_random_shard = 1`, insertions are allowed and data is forwarded randomly among all shards.

Possible values:

- 0 — Insertion is rejected if there are multiple shards and no distributed key is given.
- 1 — Insertion is done randomly among all available shards when no distributed key is given.
)", 0) \
    \
    DECLARE(Bool, output_format_arrow_low_cardinality_as_dictionary, false, R"(
Enable output LowCardinality type as Dictionary Arrow type
)", 0) \
    DECLARE(Bool, output_format_arrow_use_signed_indexes_for_dictionary, true, R"(
Use signed integers for dictionary indexes in Arrow format
)", 0, \
        {"24.1", false, true, "Use signed indexes type for Arrow dictionaries by default as it's recommended"}) \
    DECLARE(Bool, output_format_arrow_use_64_bit_indexes_for_dictionary, false, R"(
Always use 64 bit integers for dictionary indexes in Arrow format
)", 0, \
        {"24.1", false, false, "Allow to use 64 bit indexes type in Arrow dictionaries"}) \
    DECLARE(Bool, output_format_arrow_string_as_string, true, R"(
Use Arrow String type instead of Binary for String columns
)", 0, \
        {"24.3", false, true, "ClickHouse allows arbitrary binary data in the String data type, which is typically UTF-8. Parquet/ORC/Arrow Strings only support UTF-8. That's why you can choose which Arrow's data type to use for the ClickHouse String data type - String or Binary. While Binary would be more correct and compatible, using String by default will correspond to user expectations in most cases."}) \
    DECLARE(Bool, output_format_arrow_fixed_string_as_fixed_byte_array, true, R"(
Use Arrow FIXED_SIZE_BINARY type instead of Binary for FixedString columns.
)", 0, \
        {"23.2", false, true, "Use Arrow FIXED_SIZE_BINARY type for FixedString by default"}) \
    DECLARE(ArrowCompression, output_format_arrow_compression_method, "lz4_frame", R"(
Compression method for Arrow output format. Supported codecs: lz4_frame, zstd, none (uncompressed)
)", 0, \
        {"23.3", "none", "lz4_frame", "Use lz4 compression in Arrow output format by default"}) \
    DECLARE(Bool, output_format_arrow_date_as_uint16, false, R"(
Write Date values as plain 16-bit numbers (read back as UInt16), instead of converting to a 32-bit Arrow DATE32 type (read back as Date32).
)", 0, \
        {"26.2", true, false, "Write Date as Arrow DATE32 instead of plain UInt16 by default."}) \
    DECLARE(Bool, output_format_arrow_variant_as_json_string, false, R"(
Write `Variant` values as a nullable Arrow `Utf8` column holding the JSON representation of each value (as in the `JSONEachRow`
format, e.g. a `String` value is quoted), instead of an Arrow dense union. Use it for Arrow readers that do not support unions.
A `NULL` value is written as an Arrow null, except in a `Map` key, which Arrow does not allow to be null: there it is the JSON `null`.
)", 0, \
        {"26.11", false, false, "New setting to write Variant as a string with its JSON representation in a Utf8 column instead of an Arrow dense union."}) \
    DECLARE(Bool, output_format_arrow_uuid_as_fixed_byte_array, false, R"(
Write `UUID` values as plain Arrow `FixedSizeBinary(16)`, without the `arrow.uuid` extension type in the field metadata.
Use it for Arrow readers that do not support the `arrow.uuid` extension type.
)", 0, \
        {"26.11", false, false, "New setting to write UUID as plain FixedSizeBinary(16) without the `arrow.uuid` extension type."}) \
    DECLARE(ArrowUnsupportedTypes, output_format_arrow_unsupported_types, "binary", R"(
What to write for a column whose type has no first-class Arrow mapping (for example `JSON`, `Dynamic`, `QBit` or `AggregateFunction`):

- `throw` — reject the query;
- `text` — one text-form value per row (what `CAST(col AS String)` would produce), as an Arrow `Utf8` column;
- `binary` — the binary representation of each value, as an Arrow `Binary` column (the same per-value encoding as `RowBinary`).

An `AggregateFunction` column is `Binary` in `text` mode as well, because its text form is the raw aggregate state rather than text, and an Arrow `Utf8` column must hold valid UTF-8. Use `finalizeAggregation` to get a readable value.

A value written into a `Utf8` column is made to hold valid UTF-8, with each invalid sequence replaced by U+FFFD. This only affects text that a reader could not have interpreted as text anyway - a `Dynamic` holding a `String` of arbitrary bytes, for example. Use `binary` mode when the bytes have to be preserved exactly.

`output_format_arrow_string_as_string` does not apply to these columns, only to real `String` and `FixedString` ones. That keeps the Arrow type of an opaque column a statement about which encoding it holds: `Utf8` is the text form and `Binary` is the binary one, whatever that setting says.

The same applies to an aggregate state held in a `Dynamic`: the column is typed from `Dynamic`, which says nothing about what its rows hold, and the Arrow schema is fixed before any value is seen, so the state cannot be given a `Binary` column of its own the way an `AggregateFunction` column is. In `text` mode it is therefore lossy. `binary` mode keeps it. A `Variant` is not affected - it lists its alternatives, so an `AggregateFunction` among them gets its own `Binary` child.

In both `text` and `binary` the field is tagged in the Arrow schema with the `clickhouse.opaque` extension name and the original ClickHouse type name, so that a reader can tell it apart from a genuine string or binary column.

ClickHouse reads such a column back into the type the tag names only where the reading side already knows that type, because a table declares it or a structure argument such as the one `file` and `s3` take names it; it then does so inside `Array`, `Tuple`, `Map` and `Nullable` as well. Schema inference does not consult the tag, so a column read without a type named for it still arrives as `String` holding the raw payload. An alternative of a `Variant` never reads back, even with the type named, because the Arrow union its alternatives form is decoded without consulting the tags. The data written is well formed for other Arrow readers in every case.

Takes precedence over the older `output_format_arrow_unsupported_types_as_binary`, which is only consulted when this setting is left at its default.
)", 0, \
        {"26.10", "binary", "binary", "New setting superseding `output_format_arrow_unsupported_types_as_binary`, adding a `text` mode. Its default matches the previous behavior, so `compatibility` must not change it."}) \
    DECLARE(Bool, output_format_arrow_unsupported_types_as_binary, true, R"(
Output types having no conversion as raw binary data. If false - such types would raise an exception.

Superseded by `output_format_arrow_unsupported_types`: `0` means `throw` and `1` means `binary`. Only consulted when `output_format_arrow_unsupported_types` is not set explicitly.
)", 0, \
        {"26.4", false, true, "New setting to convert unsupported CH types to arrow binary instead of UNKNOWN_TYPE exception."}) \
    DECLARE(UInt64, output_format_arrow_record_batch_size, 0, R"(
Target number of rows per record batch for the `Arrow` and `ArrowStream` output formats. Combining small blocks reduces metadata and buffer-padding overhead, particularly for queries with selective filters.

Blocks accumulate until this target or [output_format_arrow_record_batch_size_bytes](#output_format_arrow_record_batch_size_bytes) is reached. A block that already meets the row or byte target is written separately, without splitting. If you set a row target, combined batches contain fewer than twice that many rows, but a single input block can be larger.

Buffering blocks can increase memory use and delay output. If the result never reaches either target, `ArrowStream` writes the first record batch only when the query finishes, though it can write the schema earlier. Leave both targets at `0` to write record batches as blocks arrive.

`0` (the default) disables the row target. Try `65409` as a starting value.
)", 0, \
        {"26.9", 0, 0, "New setting to combine small blocks in `Arrow` and `ArrowStream` output using a target row count. The default `0` preserves one record batch per block."}) \
    DECLARE(UInt64, output_format_arrow_record_batch_size_bytes, 0, R"(
Target record batch size for the `Arrow` and `ArrowStream` output formats, measured in bytes of accumulated block data. This uses the same measure as [min_insert_block_size_bytes](/reference/settings/session-settings/min-insert#min_insert_block_size_bytes). A batch is written when either this target or [output_format_arrow_record_batch_size](#output_format_arrow_record_batch_size) is reached.

Note that `LowCardinality` columns can produce Arrow batches much larger or smaller than this byte target. Repeated values expand in the output unless [output_format_arrow_low_cardinality_as_dictionary](#output_format_arrow_low_cardinality_as_dictionary) is enabled. Filtered blocks can also retain large dictionaries, so even a block with very few rows can reach the target and be written separately. For these columns, use [output_format_arrow_record_batch_size](#output_format_arrow_record_batch_size) to control the row count and set the byte target to `0`.

Buffering blocks can increase memory use and delay the first record batch until the query finishes. Leave both targets at `0` to write record batches as blocks arrive.

`0` (the default) disables the byte target. Try `1048576` (1 MiB) as a starting value.
)", 0, \
        {"26.9", 0, 0, "New setting to combine small blocks in `Arrow` and `ArrowStream` output using a target size in bytes of accumulated data. The default `0` preserves one record batch per block."}) \
    DECLARE(UInt64, output_format_arrow_row_group_size, 1000000, R"(
Maximum number of rows per record batch for Arrow and ArrowStream output formats. It may split larger incoming blocks into multiple Arrow record batches, but it does not combine smaller incoming blocks into larger record batches.
)", 0, \
        {"27.1", 1000000, 1000000, "New setting controlling the maximum number of rows per record batch from each ClickHouse block in Arrow and ArrowStream output formats."}) \
    DECLARE(UInt64, output_format_arrow_max_record_batch_size_bytes, 2147483646, R"(
Upper bound on the `Utf8`, `Binary` and `List` buffers of a single record batch in the `Arrow` and `ArrowStream` output formats, and in the Arrow record batches the `Vortex` output format is written from. A block whose strings, binary values or list elements exceed this is written as several record batches.

Unlike [output_format_arrow_record_batch_size_bytes](#output_format_arrow_record_batch_size_bytes), which is a target that combines small blocks, this is a limit that splits large ones. The default is the largest value Arrow can address, because it offsets those buffers with 32-bit integers; a larger value has no effect.

Only the buffers named above are bounded: a column of a fixed-width type has no offsets to overflow and stays in one batch. A single row never splits either, so a row above the limit still produces a batch that exceeds it.
)", 0, \
        {"26.11", 2147483646, 2147483646, "New setting bounding the size of one record batch in `Arrow` and `ArrowStream` output. The default is Arrow's own addressing limit, so it does not change behavior."}) \
    DECLARE(Bool, output_format_vortex_string_as_string, true, R"(
Write `String` columns of the `Vortex` format as `Utf8` instead of `Binary`. Vortex compresses `Utf8` better. A `Utf8` value has to be valid UTF-8 and the Vortex writer does not check that, so ClickHouse checks every value and throws an exception if one is not valid UTF-8; disable the setting to write such data as `Binary`. `FixedString` columns are always written as `Binary`. Both types are read back as `String`.
)", 0, \
        {"26.11", true, true, "New setting to write `String` columns of the `Vortex` format as `Utf8`, which Vortex compresses better than `Binary`."}) \
    DECLARE(VortexCompression, output_format_vortex_compression, "default", R"(
The preset of the compressor that writes `Vortex` files. Possible values:

- `default` — the default preset of Vortex: lightweight encodings only, which are fast to write and to decode.
- `compact` — also tries Zstd for strings and binary data and Pco for integers and floating-point numbers. The files are smaller, but slower to write and to decode. A filter or a point read on such a column decompresses the block first, so the preset fits files that are stored for a long time or read over the network.
)", 0, \
        {"26.12", "default", "default", "New setting to write `Vortex` files with the compact preset of the compressor, which also uses Zstd for strings and Pco for numbers."}) \
    DECLARE(Map, output_format_vortex_compression_by_column, "", R"(
Overrides the `Vortex` compression preset for individual top-level output columns. Keys are exact output column names, including aliases. Values are `default` or `compact`. Columns absent from the map use [output_format_vortex_compression](#output_format_vortex_compression).
)", 0, \
        {"26.12", "{}", "{}", "New setting to select the preset of the `Vortex` compressor for single columns."}) \
    DECLARE(Bool, output_format_vortex_parallel_encoding, true, R"(
Compress the data of a `Vortex` file in up to [max_threads](/reference/settings/session-settings/max-threads#max_threads) threads, the thread that writes the file included. The file is the same, byte for byte, as with the setting disabled, which compresses everything on the thread that writes the file.
)", 0, \
        {"26.12", false, true, "New setting to compress `Vortex` files in multiple threads. Before, the thread that writes the file compressed everything."}) \
    \
    DECLARE(Bool, output_format_orc_string_as_string, true, R"(
Use ORC String type instead of Binary for String columns
)", 0, \
        {"24.3", false, true, "ClickHouse allows arbitrary binary data in the String data type, which is typically UTF-8. Parquet/ORC/Arrow Strings only support UTF-8. That's why you can choose which Arrow's data type to use for the ClickHouse String data type - String or Binary. While Binary would be more correct and compatible, using String by default will correspond to user expectations in most cases."}) \
    DECLARE(ORCCompression, output_format_orc_compression_method, "zstd", R"(
Compression method for ORC output format. Supported codecs: lz4, snappy, zlib, zstd, none (uncompressed)
)", 0, \
        {"24.3", "lz4", "zstd", "Parquet/ORC/Arrow support many compression methods, including lz4 and zstd. ClickHouse supports each and every compression method. Some inferior tools, such as 'duckdb', lack support for the faster `lz4` compression method, that's why we set zstd by default."}, \
        {"23.3", "none", "lz4_frame", "Use lz4 compression in ORC output format by default"}) \
    DECLARE(UInt64, output_format_orc_row_index_stride, 10'000, R"(
Target row index stride in ORC output format
)", 0) \
    DECLARE(Double, output_format_orc_dictionary_key_size_threshold, 0.0, R"(
For a string column in ORC output format, if the number of distinct values is greater than this fraction of the total number of non-null rows, turn off dictionary encoding. Otherwise dictionary encoding is enabled
)", 0, \
        {"24.9", 0.0, 0.0, "For a string column in ORC output format, if the number of distinct values is greater than this fraction of the total number of non-null rows, turn off dictionary encoding. Otherwise dictionary encoding is enabled"}) \
    DECLARE(UInt64, output_format_orc_compression_block_size, 262144, R"(
The size of the compression block in bytes for ORC output format.
)", 0, \
        {"25.8", 65536, 262144, "New setting"}) \
    DECLARE(String, output_format_orc_writer_time_zone_name, "GMT", R"(
The time zone name for ORC writer, the default ORC writer's time zone is GMT.
)", 0, \
        {"25.1", "GMT", "GMT", "The time zone name for ORC writer, the default ORC writer's time zone is GMT."}) \
    \
    DECLARE(CapnProtoEnumComparingMode, format_capn_proto_enum_comparising_mode, FormatSettings::CapnProtoEnumComparingMode::BY_VALUES, R"(
How to map ClickHouse Enum and CapnProto Enum
)", 0) \
    \
    DECLARE(Bool, format_capn_proto_use_autogenerated_schema, true, R"(
Use autogenerated CapnProto schema when format_schema is not set
)", 0) \
    DECLARE(UInt64, format_capn_proto_max_message_size, 1_GiB, R"(
Maximum size of a single CapnProto message in bytes. This protects against malformed or corrupted data causing excessive memory allocation. Default is 1 GiB.
)", 0, \
        {"25.12", 0, 1_GiB, "Prevent allocating large amount of memory"}) \
    DECLARE(Bool, format_protobuf_use_autogenerated_schema, true, R"(
Use autogenerated Protobuf when format_schema is not set
)", 0) \
    DECLARE(String, output_format_schema, "", R"(
The path to the file where the automatically generated schema will be saved in [Cap'n Proto](/reference/formats/CapnProto) or [Protobuf](/reference/formats/Protobuf/Protobuf) formats.

Since version 27.1, the server does not replace an existing file: if the file holds a different schema, the query fails, and a file with the same schema is used as is.
The file cannot be in the `__cache__` subdirectory of `format_schema_path`.
)", 0) \
    \
    DECLARE(String, input_format_mysql_dump_table_name, "", R"(
Name of the table in MySQL dump from which to read data
)", 0) \
    DECLARE(Bool, input_format_mysql_dump_map_column_names, true, R"(
Match columns from table in MySQL dump and columns from ClickHouse table by names
)", 0) \
    \
    DECLARE(UInt64, output_format_sql_insert_max_batch_size, DEFAULT_BLOCK_SIZE, R"(
The maximum number  of rows in one INSERT statement.
)", 0) \
    DECLARE(String, output_format_sql_insert_table_name, "table", R"(
The name of table in the output INSERT query
)", 0) \
    DECLARE(Bool, output_format_sql_insert_include_column_names, true, R"(
Include column names in INSERT query
)", 0) \
    DECLARE(Bool, output_format_sql_insert_use_replace, false, R"(
Use REPLACE statement instead of INSERT
)", 0) \
    DECLARE(Bool, output_format_sql_insert_quote_names, true, R"(
Quote column names with '`' characters
)", 0) \
    \
    DECLARE(String, input_format_sqlite_table_name, "", R"(
Name of the table in SQLite input from which to read data. If empty, the first table from the SQLite database is used.
)", 0, \
        {"26.10", "", "", "New setting for the `SQLite` input format: the name of the table to read."}) \
    DECLARE(String, output_format_sqlite_table_name, "table", R"(
Name of the table in SQLite output
)", 0, \
        {"26.10", "table", "table", "New setting for the `SQLite` output format: the name of the table to write."}) \
    DECLARE(String, output_format_puffin_blob_type, "deletion-vector-v1", R"(
Type of the blobs written by the `Puffin` output format. Possible values:
- `deletion-vector-v1` - the input has two columns: the referenced data file and deleted row positions; one deletion vector blob is written per referenced data file.
- `apache-datasketches-theta-v1` - every input column becomes one Apache DataSketches Theta sketch blob over its non-null values, with the `ndv` property set to the estimated number of distinct values, as Iceberg writes column statistics.
)", 0, \
        {"26.11", "deletion-vector-v1", "deletion-vector-v1", "New setting for the `Puffin` output format: the type of the written blobs."}) \
    DECLARE(String, output_format_puffin_field_ids, "", R"(
Comma-separated Iceberg field ids of the input columns, written to the `fields` of `apache-datasketches-theta-v1` blobs by the `Puffin` output format. Required to write Theta sketches.
)", 0, \
        {"26.11", "", "", "New setting for the `Puffin` output format: Iceberg field ids of the columns for Theta sketch blobs."}) \
    DECLARE(Int64, output_format_puffin_snapshot_id, -1, R"(
Iceberg snapshot id written to `apache-datasketches-theta-v1` blobs by the `Puffin` output format: the snapshot the statistics were computed from. Required to write Theta sketches.
)", 0, \
        {"26.11", -1, -1, "New setting for the `Puffin` output format: the snapshot id of Theta sketch blobs."}) \
    DECLARE(Int64, output_format_puffin_sequence_number, -1, R"(
Iceberg sequence number written to `apache-datasketches-theta-v1` blobs by the `Puffin` output format: the sequence number of the snapshot the statistics were computed from. Required to write Theta sketches.
)", 0, \
        {"26.11", -1, -1, "New setting for the `Puffin` output format: the sequence number of Theta sketch blobs."}) \
    \
    DECLARE(String, input_format_excel_sheet, "", R"(
The sheet to read from `XLSX` and `XLS` input: its name, or its 1-based index if no sheet has such a name. If empty, the first visible worksheet is read.
)", 0, \
        {"26.12", "", "", "New setting for the `XLSX` and `XLS` input formats: the sheet to read."}) \
    DECLARE(String, input_format_excel_range, "", R"(
The range of cells to read from `XLSX` and `XLS` input, like `B2:D10`. The range can be open-ended: `B2:D` (from row 2 to the end of the data), `A:C` (whole columns), `3:10` (whole rows), or just the top-left cell like `B2`. If empty, the used range of the sheet is read. A range with the last column has all its columns, even if the last ones are empty.
)", 0, \
        {"26.12", "", "", "New setting for the `XLSX` and `XLS` input formats: the range of cells to read."}) \
    DECLARE(UInt64Auto, input_format_excel_header, "auto", R"(
Whether the first row of the range in `XLSX` and `XLS` input is a header with the column names. Possible values: `1`, `0`, or `auto` - the first row is a header if all its non-empty cells are strings.
)", 0, \
        {"26.12", "auto", "auto", "New setting for the `XLSX` and `XLS` input formats: whether the first row is a header."}) \
    DECLARE(Bool, input_format_excel_skip_empty_rows, true, R"(
Skip empty rows inside the data in `XLSX` and `XLS` input. If disabled, empty rows are read as rows with all values empty (`NULL` or default values). Empty rows before and after the data are skipped, unless the range is set by `input_format_excel_range`: then the empty rows from its first row and up to its last row are read too.
)", 0, \
        {"26.12", true, true, "New setting for the `XLSX` and `XLS` input formats: skip empty rows."}) \
    DECLARE(String, output_format_xlsx_sheet_name, "Sheet1", R"(
The name of the sheet in `XLSX` output. If the output has more rows than a sheet can contain, the following sheets are named with a suffix like ` (2)`.
)", 0, \
        {"26.12", "Sheet1", "Sheet1", "New setting for the `XLSX` output format: the name of the sheet."}) \
    DECLARE(Bool, output_format_xlsx_write_header, true, R"(
Write the column names in the first row of each sheet in `XLSX` output.
)", 0, \
        {"26.12", true, true, "New setting for the `XLSX` output format: write the column names."}) \
    \
    DECLARE(Bool, output_format_values_escape_quote_with_quote, false, R"(
If true escape ' with '', otherwise quoted with \\'
)", 0, \
        {"24.2", false, false, "If true escape ' with '', otherwise quoted with \\'"}) \
    \
    DECLARE(Bool, output_format_bson_string_as_string, false, R"(
Use BSON String type instead of Binary for String columns.
)", 0) \
    DECLARE(Bool, input_format_bson_skip_fields_with_unsupported_types_in_schema_inference, false, R"(
Skip fields with unsupported types while schema inference for format BSON.
)", 0) \
    \
    DECLARE(Bool, format_display_secrets_in_show_and_select, false, R"(
Enables or disables showing secrets in `SHOW` and `SELECT` queries for tables, databases,
table functions, and dictionaries.

It also controls whether secrets embedded in setting values (such as a password in
`format_avro_schema_registry_url`) are shown in `system.settings`, `system.processes`,
`system.settings_profile_elements` and in `SHOW CREATE USER` / `SHOW CREATE SETTINGS PROFILE`.

User wishing to see secrets must also have
[`display_secrets_in_show_and_select` server setting](/reference/settings/server-settings/settings/other#display_secrets_in_show_and_select)
turned on and a
[`displaySecretsInShowAndSelect`](/reference/statements/grant#displaysecretsinshowandselect) privilege.

Possible values:

-   0 — Disabled.
-   1 — Enabled.
)", IMPORTANT) \
    DECLARE(Bool, precise_float_parsing, true, R"(
Use the precise float parsing algorithm, which always returns the closest representable value to the input. When disabled, a faster but less accurate algorithm is used that may differ from the precise result by the least significant bits.
)", 0, \
        {"26.7", false, true, "Use the precise (closest-representable) float parsing algorithm by default, now that it is faster than the previous fast algorithm. Set to false to restore the pre-26.7 fast-but-less-accurate parsing in conversion functions."}) \
    DECLARE(DateTimeOverflowBehavior, date_time_overflow_behavior, "ignore", R"(
Defines the behavior when [Date](/reference/data-types/date), [Date32](/reference/data-types/date32), [DateTime](/reference/data-types/datetime), [DateTime64](/reference/data-types/datetime64), [Time](/reference/data-types/time), [Time64](/reference/data-types/time64) or numeric values (integers and floating-point numbers) are converted into `Date`, `Date32`, `DateTime`, `DateTime64`, `Time` or `Time64` but the value cannot be represented in the result type. `Decimal` values can be converted only into `DateTime64` and `Time64`, and those conversions follow this setting as well; a `Decimal` converted into `Date`, `Date32`, `DateTime` or `Time` is rejected regardless of the setting. It also applies when a `Date` or `DateTime` is parsed from text, including by an input format.

Possible values:

- `ignore` — Silently ignore overflows. For conversions between date and time types the result is undefined (the value may wrap around); a numeric value is saturated to the range boundaries of the result type.
- `throw` — Throw an exception in case of overflow.
- `saturate` — Saturate the result. If the value is smaller than the smallest value that can be represented by the target type, the result is chosen as the smallest representable value. If the value is bigger than the largest value that can be represented by the target type, the result is chosen as the largest representable value.

The accurate casts (`accurateCast`, `accurateCastOrNull`, `accurateCastOrDefault`) do not depend on this setting: an unrepresentable value is always rejected, reported as `NULL` or replaced with the default value, respectively.

The setting applies to conversions done by `CAST` and the conversion functions, including those an `INSERT ... VALUES` expression template or an `INSERT ... SELECT` performs. A constant expression that the `Values` format evaluates without a template (the fallback enabled by `input_format_values_interpret_expressions`) and the `values` table function follow it for `DateTime64` and `Time64` in every mode. For an integer put into a `Date`, `Date32`, `DateTime` or `Time` column there, `throw` and `saturate` take effect as for `CAST` of that integer, while under the default `ignore` an out-of-range integer is rejected rather than wrapped. So is an out-of-range integer of a `Dynamic` value under any mode, because it is not known whether it is a plain number or, for example, the day number of a `Date32`; a floating-point number, and a wide integer outside the range of the type, is rejected for these types regardless of the setting. The `values` table function rejects such a value, and the `Values` format rejects it too, unless `input_format_null_as_default` is enabled, in which case it inserts the default value of the column.

Default value: `ignore`.
)", 0) \
    DECLARE(Bool, validate_experimental_and_suspicious_types_inside_nested_types, true, R"(
Validate usage of experimental and suspicious types inside nested types like Array/Map/Tuple
)", 0, \
        {"24.2", false, true, "Validate usage of experimental and suspicious types inside nested types"}) \
    \
    DECLARE(IdentifierQuotingRule, show_create_query_identifier_quoting_rule, IdentifierQuotingRule::WhenNecessary, R"(
Controls when identifiers are quoted in `SHOW CREATE` output. `when_necessary` (default) quotes identifiers where required to produce valid, unambiguous SQL; `user_display` quotes identifiers that are SQL keywords; `always` quotes every identifier. This setting controls whether quoting is added; `show_create_query_identifier_quoting_style` controls the quote characters and escaping.
)", 0, \
        {"24.10", "when_necessary", "when_necessary", "New setting."}) \
    DECLARE(IdentifierQuotingStyle, show_create_query_identifier_quoting_style, IdentifierQuotingStyle::Backticks, R"(
Controls how quoted identifiers are written in `SHOW CREATE` output. `Backticks` (default) uses ClickHouse-style backticks, `DoubleQuotes` uses double quotes with ClickHouse escaping, and `BackticksMySQL` uses MySQL-compatible backticks where embedded backticks are doubled. This setting does not control which identifiers are quoted; use `show_create_query_identifier_quoting_rule` for that.
)", 0, \
        {"24.10", "Backticks", "Backticks", "New setting."}) \
    DECLARE(UInt64, output_format_image_width, 1024, R"(
The width of the output image in pixels for image output formats such as `PNG`.

Default value: 1024.
)", 0, \
        {"26.6", 1024, 1024, "New setting controlling the width of the output image for image output formats such as PNG."}) \
    DECLARE(UInt64, output_format_image_height, 1024, R"(
The height of the output image in pixels for image output formats such as `PNG`.

Default value: 1024.
)", 0, \
        {"26.6", 1024, 1024, "New setting controlling the height of the output image for image output formats such as PNG."}) \
    DECLARE(String, output_format_image_terminal_mode, "", R"(
For image output formats such as `PNG`, output the image directly to the terminal using an inline image protocol instead of writing the raw image bytes.

Possible values:
- `` (empty) — write the raw image bytes (the default).
- `iterm` — use the iTerm2 inline image protocol.
- `kitty` — use the Kitty graphics protocol.
- `sixel` — use the Sixel protocol.
- `auto` — if the output is a terminal, detect its capabilities and use `iterm`, `kitty`, or `sixel` (in this order); otherwise write the raw image bytes.

Default value: `` (empty).
)", 0, \
        {"26.6", "", "", "New setting controlling whether image output formats such as PNG are rendered directly to the terminal using an inline image protocol."}) \
    DECLARE(UInt64, output_format_image_time_multiplier_seconds, 1, R"(
The numerator of the time unit of the `t` column, in seconds, for image output formats such as `PNG`.

The presence of a `t` column makes the format produce an animation, in which `t` is the relative time offset
of the frame. One unit of `t` corresponds to `output_format_image_time_multiplier_seconds / output_format_image_time_divisor_seconds` seconds.
With the default values (`1` and `60`), one unit of `t` is 1/60 of a second.

Default value: 1.
)", 0, \
        {"26.8", 1, 1, "New setting controlling the numerator of the time unit of the `t` column, which makes image output formats such as `PNG` produce an animation."}) \
    DECLARE(UInt64, output_format_image_time_divisor_seconds, 60, R"(
The denominator of the time unit of the `t` column, in seconds, for image output formats such as `PNG`.

See [`output_format_image_time_multiplier_seconds`](#output_format_image_time_multiplier_seconds).

Default value: 60.
)", 0, \
        {"26.8", 60, 60, "New setting controlling the denominator of the time unit of the `t` column, which makes image output formats such as `PNG` produce an animation."}) \
    DECLARE(Bool, output_format_image_streaming_animation, false, R"(
For image output formats such as `PNG`, write each frame of an animation as soon as the next value of the `t` column is seen, instead of buffering all the frames in memory until the end of the query.

Only one frame is kept in memory, and the frames reach the output while the query is still running. In exchange, the values of `t` must be non-decreasing, otherwise the query throws an exception, and the number of frames is not known when the header of the animation has to be written, so the declared frame count is an upper bound rather than the exact value. Browsers play such a file, but decoders that trust the declared count report an error after the last real frame.

Default value: `false`.
)", 0, \
        {"26.8", false, false, "New setting controlling whether image output formats such as `PNG` write each frame of an animation as soon as the next value of `t` is seen, instead of buffering all the frames in memory."}) \
    DECLARE(ChartType, chart_type, "auto", R"(
The kind of the chart drawn by the [`Chart`](/reference/formats/Chart) output format.

Possible values:
- `auto` — chosen by the column of the X axis: `line` for dates and times, `bar` for strings and other types that are neither numbers nor dates, and for numbers `line` if the values go in ascending order and `scatter` otherwise.
- `line` — a line per series.
- `bar` — bars. They are horizontal if the X column is neither a number nor a date or time, and vertical otherwise.
- `scatter` — a point per row.
- `sparkline` — a compact line for each series, scaled to the range of that series. The rows share the same X scale.
- `horizon` — a row for each series. Three overlapping bands show the distance from zero on a common scale. Blue shows positive values and orange shows negative values.
- `heatmap` — a grid of tiles whose colors show the number of rows, or the sum of the values, in every tile. It is never chosen automatically. The first column that is a number, a date or a time is the X axis. The next column is the Y axis: the second coordinate if it is numeric, and a row for each of its values otherwise; without it, the heatmap is a horizontal stripe. The rest of the numeric columns are the values (see `chart_value`), and the other column is the series (see `chart_series`).

The `chart_*` settings describe a chart independently of the way it is drawn. An application that draws charts by itself can request the data in another format and read the same settings.
)", 0, \
        {"26.12", "auto", "auto", "New setting: the kind of the chart for the `Chart` output format."}) \
    DECLARE(ChartOutput, chart_output, "auto", R"(
The representation of the chart written by the [`Chart`](/reference/formats/Chart) output format.

Possible values:
- `auto` — `unicode` if the output is a terminal, `svg` otherwise.
- `unicode` — text made of Unicode block and Braille characters. It is colored with ANSI escape sequences according to the setting [`output_format_pretty_color`](#output_format_pretty_color), and it is made of ASCII characters only if the setting [`output_format_pretty_grid_charset`](#output_format_pretty_grid_charset) is `ASCII`.
- `svg` — a standalone SVG document.
)", 0, \
        {"26.12", "auto", "auto", "New setting: the representation of the chart written by the `Chart` output format."}) \
    DECLARE(String, chart_x, "", R"(
The name of the column for the X axis of the [`Chart`](/reference/formats/Chart) output format. If empty, the first column of the result is used, and if the result has a single column, the row number is. For a heatmap, the first column that is a number, a date or a time is used.
)", 0, \
        {"26.12", "", "", "New setting: the column for the X axis of the `Chart` output format."}) \
    DECLARE(String, chart_y, "", R"(
A comma-separated list of the names of the columns to draw along the Y axis by the [`Chart`](/reference/formats/Chart) output format, each as a separate series. The names are written as identifiers, so a name with special characters is quoted with backticks. If empty, all numeric columns that have no other role are used.

For a heatmap, it is the name of a single column: a numeric one is the second coordinate, and every distinct value of a column of another type is a row. If empty, the first column of the result that has no other role is used.

For `sparkline` and `horizon`, if `chart_value` is set, `chart_y` names the column that identifies the rows.
)", 0, \
        {"26.12", "", "", "New setting: the columns for the Y axis of the `Chart` output format."}) \
    DECLARE(String, chart_series, "", R"(
The name of the column whose values split the rows into separate series in the [`Chart`](/reference/formats/Chart) output format. If empty, the only column that is neither the X column nor a numeric one is used, if there is one.

In a heatmap, every series has a color, and the colors are mixed in the tiles. If empty, the column that is not numeric and is neither the X column nor the Y column is used: the first column after the X column is the Y column, so `x, y, category` is a heatmap with a color for every category, and `x, category` is a heatmap with a row for every category.
)", 0, \
        {"26.12", "", "", "New setting: the column that splits the rows into series in the `Chart` output format."}) \
    DECLARE(String, chart_value, "", R"(
A comma-separated list of the names of the numeric columns whose values are added up in the tiles of a heatmap drawn by the [`Chart`](/reference/formats/Chart) output format (`chart_type = 'heatmap'`). If empty, the numeric columns after the X column and the Y column are used, and if there are none, the tiles show the number of rows. With several columns, every column has a color, and the colors are mixed in the tiles. The values cannot be negative.

Name the column explicitly to draw a heatmap with a single coordinate and a value, such as `SELECT hour, count()`: by default, the column after the X column is the Y column.

For `sparkline` and `horizon`, this setting can name the measurements to plot. In this case, name the column that identifies the rows with `chart_y` or `chart_series`. The measurements can be negative.
)", 0, \
        {"26.12", "", "", "New setting: the columns of the values of a heatmap drawn by the `Chart` output format."}) \
    DECLARE(String, chart_title, "", R"(
The title of the chart drawn by the [`Chart`](/reference/formats/Chart) output format.
)", 0, \
        {"26.12", "", "", "New setting: the title of the chart drawn by the `Chart` output format."}) \
    DECLARE(UInt64, chart_text_width, 0, R"(
The width in characters of the chart drawn by the [`Chart`](/reference/formats/Chart) output format as text (the `unicode` output). 0 means the width of the terminal, or 80 characters if the output is not a terminal. Otherwise, the value is from 20 to 1000. The size of an image is set separately, by [`chart_image_width`](#chart_image_width) and [`chart_image_height`](#chart_image_height), so both sizes can be set at once, and each representation takes its own.
)", 0, \
        {"26.12", 0, 0, "New setting: the width in characters of the chart drawn by the `Chart` output format as text."}) \
    DECLARE(UInt64, chart_text_height, 0, R"(
The height in lines of the chart drawn by the [`Chart`](/reference/formats/Chart) output format as text (the `unicode` output). 0 means a height chosen by the width and limited by the height of the terminal. Otherwise, the value is from 5 to 1000. A chart of horizontal bars is as high as the number of its bars requires, and so is a heatmap whose rows are the values of a column. With automatic height, a sparkline takes one line per series and a horizon chart takes two.
)", 0, \
        {"26.12", 0, 0, "New setting: the height in lines of the chart drawn by the `Chart` output format as text."}) \
    DECLARE(UInt64, chart_image_width, 0, R"(
The width in pixels of the chart drawn by the [`Chart`](/reference/formats/Chart) output format as an image (the `svg` output). 0 means 800 pixels. Otherwise, the value is from 100 to 16384. The size of the text is set separately, by [`chart_text_width`](#chart_text_width) and [`chart_text_height`](#chart_text_height).
)", 0, \
        {"26.12", 0, 0, "New setting: the width in pixels of the chart drawn by the `Chart` output format as an image."}) \
    DECLARE(UInt64, chart_image_height, 0, R"(
The height in pixels of the chart drawn by the [`Chart`](/reference/formats/Chart) output format as an image (the `svg` output). 0 means 400 pixels. Otherwise, the value is from 60 to 16384. For horizontal bars, heatmaps with a row per category, sparklines and horizon charts, the automatic height depends on the number of rows.
)", 0, \
        {"26.12", 0, 0, "New setting: the height in pixels of the chart drawn by the `Chart` output format as an image."}) \
    DECLARE(UInt64, chart_grid_size, 0, R"(
The largest number of tiles along the horizontal axis of a heatmap drawn by the [`Chart`](/reference/formats/Chart) output format as an image (the `svg` output). The actual number can be less, so that the boundaries of the tiles are at round numbers. The tiles are about squares, so the number of tiles along the vertical axis follows from it. 0 means tiles of about 10 pixels. If the values of a coordinate are fewer than that and at equal distances from each other, every value has a tile of its own, and the tiles are larger. The maximum is 1000. In the `unicode` output, a tile is a character, and this setting is not used.
)", 0, \
        {"26.12", 0, 0, "New setting: the number of tiles along the horizontal axis of a heatmap drawn by the `Chart` output format as an image."}) \
    DECLARE(UInt64, chart_max_rows, 1000000, R"(
The maximum number of rows in the result that the [`Chart`](/reference/formats/Chart) output format accepts. The format keeps the whole result in memory until the end of the query. If the result has more rows, an exception is thrown: a chart of a part of the data would be misleading. Aggregate the data in the query instead. 0 means no limit.
)", 0, \
        {"26.12", 1000000, 1000000, "New setting: the maximum number of rows that the `Chart` output format accepts."}) \
    DECLARE(UInt64, input_format_max_block_size_bytes, 0, R"(
Limits the size of the blocks formed during data parsing in input formats in bytes. Used in row based input formats when block is formed on ClickHouse side.
0 means no limit in bytes.
)", 0, \
        {"25.5", 0, 0, "New setting to limit bytes size if blocks created by input format"}) \
    DECLARE(UInt64, input_format_json_max_string_column_growth_step, 0, R"(
When building the JSON column's internal String buffers while parsing JSON from string, cap the power-of-two growth at this many bytes: once the reserved size reaches this value, the buffer grows by increments of this size instead of doubling. This bounds over-allocation for large JSON columns. 0 means unlimited (pure doubling).
)", 0, \
        {"26.8", 0, 0, "New setting to cap the power-of-two growth of the JSON column's internal String buffers while materializing JSON, bounding over-allocation."}) \
    DECLARE(UInt64, input_format_max_block_wait_ms, 0, R"(
Limits the maximum time in milliseconds to wait before emitting a block during parsing in row-based input formats. 0 means no limit.

<Note>
This option only works if `input_format_connection_handling` is enabled. Setting a value also disables parallel parsing and makes deduplication impossible.
</Note>

<Note>
For streaming inserts, you must also set `min_insert_block_size_rows=0` and `min_insert_block_size_bytes=0`. Otherwise, parsed blocks may still be accumulated in memory by the block squashing stage until those thresholds are reached, preventing timely inserts.
</Note>

**Example: streaming Wikipedia recent changes into ClickHouse**

```bash
clickhouse-client --query 'CREATE TABLE wikipedia_edits (data JSON)'

curl -sS --globoff -H 'Accept: application/json' --no-buffer \
  'https://stream.wikimedia.org/v2/stream/recentchange' \
  | clickhouse-client \
      --query 'INSERT INTO wikipedia_edits FORMAT JSONAsObject' \
      --input_format_max_block_wait_ms 1000 \
      --input_format_connection_handling 1 \
      --min_insert_block_size_rows 0 \
      --min_insert_block_size_bytes 0
```
)", 0, \
        {"26.2", 0, 0, "New setting to limit maximum wait time in milliseconds before a block is emitted by input format"}) \
    DECLARE(Bool, input_format_connection_handling, false, R"(
    When this option is enabled, if the connection closes unexpectedly, any remaining data in the buffer will be parsed and processed instead of being treated as an error

<Note>
Enabling this option disables parallel parsing and makes deduplication impossible
</Note>
)", 0, \
        {"26.2", false, false, "New setting to allow parsing and processing remaining data in the buffer if the connection closes unexpectedly"}) \
    DECLARE(Bool, input_format_protobuf_oneof_presence, false, R"(
Indicate which field of protobuf oneof was found by means of setting enum value in a special column
)", 0, \
        {"25.9", false, false, "New setting"}) \
    DECLARE(Bool, input_format_parquet_allow_geoparquet_parser, true, R"(
When reading Parquet files, decode geometry columns as ClickHouse geo types (`Point`, `MultiPoint`, `LineString`, `Polygon`, `MultiLineString`, `MultiPolygon` or `Geometry`). Applies to columns described by the GeoParquet `geo` metadata and to columns annotated with the Parquet `GEOMETRY` or `GEOGRAPHY` logical type. If disabled, such columns are read as `String` with the raw WKB (or WKT) bytes, unless a geo type is requested explicitly. Columns with a native (GeoArrow) encoding of GeoParquet 1.1 are then read as the underlying nested `Array` and `Tuple` types.
)", 0, \
        {"25.5", false, true, "A new setting to use geo columns in parquet file"}) \
    DECLARE(Bool, input_format_parquet_detect_variant_by_structure, true, R"(
Read a Parquet group that has no `VARIANT` logical type, but has the layout of an unshredded variant (a `metadata` and a `value` field of type `BYTE_ARRAY`), as a variant, i.e. as `Dynamic`, instead of `Tuple`. Spark 4.0 writes variant columns this way. Groups annotated with the `VARIANT` logical type are always read as a variant.
)", 0, \
        {"26.10", false, true, "New setting to read Spark variant columns, which have no `VARIANT` logical type, as `Dynamic` instead of `Tuple`"}) \
    DECLARE(Bool, output_format_parquet_geometadata, true, R"(
Allow to write information about geo columns in parquet metadata and encode columns in WKB format.
)", 0, \
        {"25.7", false, true, "A new setting to allow to write information about geo columns in parquet metadata and encode columns in WKB format."}) \
    DECLARE(Bool, output_format_parquet_geometry_logical_type, false, R"(
Annotate geo columns written as WKB (see `output_format_parquet_geometadata`) with the Parquet `GEOMETRY` logical type and write `GeospatialStatistics` (bounding box and geometry types) instead of min/max statistics. When disabled, geo columns are written as unannotated `BYTE_ARRAY` with min/max statistics. Regardless of this setting, `output_format_parquet_geometadata` writes the GeoParquet `geo` metadata for supported geo types, including a `Geometry` column with an empty list of geometry types, so it is read back as `Geometry` by default. Readers that support the logical type can recognize geo columns even without the `geo` metadata. Has no effect if `output_format_parquet_geometadata` is disabled. Disabled by default because readers that do not know this logical type (e.g. Arrow C++ and `pyarrow` before version 20) cannot open the whole file.
)", 0, \
        {"26.11", false, false, "New setting"}) \
    DECLARE(Bool, output_format_parquet_write_file_logical_type, false, R"(
Write a named `Tuple` whose element names are all fields of the Parquet `FILE` logical type (`uri`, `offset`, `size`, `content_type`, `checksum`, `inline`; any non-empty subset in any order) as a group annotated with the `FILE` logical type, which represents a reference to a range of bytes stored inline or in an external file. The `offset` and `size` elements must be integers (written as `INT64`), the other elements must be `String` or `FixedString` (`inline` is written as `BYTE_ARRAY` without annotation, the others as `STRING`). As the specification requires, every field is written as `OPTIONAL`. Values are written as is, without checking that they form a valid reference.

When reading, a `FILE`-annotated group is always read as such a `Tuple` of `Nullable` elements.
)", 0, \
        {"26.10", false, false, "New setting to write a named `Tuple` with fields of the Parquet `FILE` logical type as a `FILE`-annotated group."}) \
    DECLARE(Bool, into_outfile_create_parent_directories, false, R"(
Automatically create parent directories when using INTO OUTFILE if they do not already exists.
)", 0, \
        {"25.11", false, false, "New setting"}) \
    DECLARE(InputFormatColumnMatchingCaseSensitivity, input_format_column_name_matching_mode, FormatSettings::InputFormatColumnMatchingCaseSensitivity::AUTO, R"(
Defines the column name matching mode when ingesting data through various formats (including but not limited to JSONEachRow, CSVWithNames, JSONColumns, BSONEachRow, RowBinaryWithNames).
Supported modes:
    - match_case: match case-sensitively
    - ignore_case: match case-insensitively
    - auto: first tries to match case-sensitively, if fails, tries to match case-insensitively.
)", 0, \
        {"26.5", "match_case", "auto", "Match input column names case-sensitively first and fall back to case-insensitive matching, instead of requiring an exact case match."}, \
        {"26.4", "match_case", "match_case", "New setting."}) \
    DECLARE(Bool, input_format_detect_utf_bom, true, R"(
Detect UTF-16 and UTF-32 Byte Order Marks (BOM) in text input formats (such as CSV, TSV, and JSONEachRow) and convert the input to UTF-8 on the fly.
)", 0, \
        {"27.1", false, true, "New setting to detect UTF-16/32 BOM in text input formats."}) \
    DECLARE(Bool, input_format_utf_replace_invalid_sequences, true, R"(
When converting UTF-16 or UTF-32 input to UTF-8, replace invalid byte sequences with Unicode replacement character (U+FFFD). If false, an exception is thrown upon encountering invalid sequences.
)", 0, \
        {"27.1", false, true, "New setting to control whether invalid UTF sequences are replaced with U+FFFD or throw an exception."}) \

// End of FORMAT_FACTORY_SETTINGS

#define OBSOLETE_FORMAT_SETTINGS(M, ALIAS) \
    /** Obsolete format settings that do nothing but left for compatibility reasons. Remove each one after half a year of obsolescence. */ \
    MAKE_OBSOLETE(M, Bool, input_format_arrow_import_nested, false) \
    MAKE_OBSOLETE(M, Bool, input_format_parquet_import_nested, false) \
    MAKE_OBSOLETE(M, Bool, input_format_orc_import_nested, false) \
    MAKE_OBSOLETE(M, Bool, output_format_enable_streaming, false) \
    MAKE_OBSOLETE(M, Bool, input_format_parquet_use_native_reader, false, \
        {"24.6", false, false, "When reading Parquet files, to use native reader instead of arrow reader."}) \
    MAKE_OBSOLETE(M, Bool, input_format_parquet_use_native_reader_v3, true, \
        {"26.5", true, true, "Obsolete setting, the native reader v3 is now always used."}, \
        {"25.11", false, true, "Seems stable"}, \
        {"25.8", false, false, "New setting"}) \
    MAKE_OBSOLETE(M, Bool, input_format_orc_use_fast_decoder, true, \
        {"26.7", true, true, "Obsolete setting, the native ClickHouse ORC decoder is now always used (the Apache Arrow-based ORC reader has been removed)."}) \
    MAKE_OBSOLETE(M, Bool, input_format_arrow_use_native_reader, true, \
        {"26.8", true, true, "Obsolete setting, the native ClickHouse reader is now always used for the `Arrow` and `ArrowStream` formats (the Apache Arrow library-based reader has been removed)."}, \
        {"26.7", false, true, "New setting to use the native ClickHouse reader for the Arrow and ArrowStream formats instead of the Apache Arrow library."}) \
    MAKE_OBSOLETE(M, Bool, output_format_arrow_use_native_writer, true, \
        {"26.8", true, true, "Obsolete setting, the native ClickHouse writer is now always used for the `Arrow` and `ArrowStream` formats (the Apache Arrow library-based writer has been removed)."}, \
        {"26.7", false, true, "New setting to use the native ClickHouse writer for the Arrow and ArrowStream formats instead of the Apache Arrow library."}) \
    MAKE_OBSOLETE(M, Bool, output_format_parquet_use_custom_encoder, true, \
        {"26.5", true, true, "Obsolete setting, the custom encoder is now always used."}, \
        {"24.5", false, true, "Enable custom Parquet encoder."}) \
    MAKE_OBSOLETE(M, ParquetVersion, output_format_parquet_version, "2.latest", \
        {"26.5", "2.latest", "2.latest", "Obsolete setting, the custom encoder always writes Parquet V2.6+."}, \
        {"23.3", "1.0", "2.latest", "Use latest Parquet format version for output format"}) \
    MAKE_OBSOLETE(M, Bool, output_format_parquet_compliant_nested_types, true, \
        {"26.5", true, true, "Obsolete setting, the custom encoder always uses compliant nested types."}, \
        {"23.5", false, true, "Change an internal field name in output Parquet file schema."}) \
    MAKE_OBSOLETE(M, Bool, output_format_parquet_unsupported_types_as_binary, false, \
        {"26.5", false, false, "Obsolete setting, the native writer always throws UNKNOWN_TYPE for unsupported types."}, \
        {"26.4", false, false, "New setting to convert unsupported CH types to parquet (arrow) binary instead of UNKNOWN_TYPE exception."}) \

#endif // __CLION_IDE__

#define LIST_OF_ALL_FORMAT_SETTINGS(M, ALIAS) \
    FORMAT_FACTORY_SETTINGS(M, ALIAS) \
    OBSOLETE_FORMAT_SETTINGS(M, ALIAS)
