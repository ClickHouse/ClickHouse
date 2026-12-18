-- Fractions, signed offsets, calendar validation and suffixes that require the general parser.
SELECT s, parseDateTime64BestEffortOrNull(s, 9, 'UTC')
FROM
(
    SELECT arrayJoin([
        '2024-02-29',
        '2023-02-29',
        '2024-02-29 12:34:56',
        '2024-02-29T12:34:56.123Z',
        '2024-02-29T12:34:56.000456+05:30',
        '2024-02-29T12:34:56.123456789-00:30',
        '2024-02-29T12:34:56.123456789123Z',
        '2024-02-29T12:34:56.01234+0130',
        '2024-02-29T12:34:56.123.456',
        '2024-02-29T12:34:56Z_',
        '2024-02-29,12:34:56',
        '2024-01-01 01:02:03 PM',
        '1700000000',
        '1700000000.01',
        '170000000x'
    ]) AS s
);

-- The same prefix may end at a buffer boundary or continue into a fraction and time zone.
INSERT INTO FUNCTION file(currentDatabase() || '_canonical_tokens.tsv', 'RawBLOB')
SELECT '2024-02-29T12:34:56.123456+05:30\n2024-01-01 00:00:00Z\n'
SETTINGS engine_file_truncate_on_insert = 1;

SELECT t
FROM file(currentDatabase() || '_canonical_tokens.tsv', 'TSV', 't DateTime64(6, \'UTC\')')
ORDER BY t
SETTINGS date_time_input_format = 'best_effort', input_format_parallel_parsing = 0, input_format_tsv_detect_header = 0,
    max_read_buffer_size = 19, storage_file_read_method = 'pread';
