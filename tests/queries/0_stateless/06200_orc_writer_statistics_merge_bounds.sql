-- Tags: no-fasttest
-- Tag no-fasttest: requires the ORC output and input formats, which are not built in fasttest.

-- The native ORC writer keeps one statistics builder per column per row group and then combines
-- them, first into the statistics of the stripe and finally into the statistics of the file
-- (ORC::StatisticsBuilder::merge, src/Processors/Formats/Impl/ORC/Statistics.cpp).
-- `output_format_orc_row_index_stride = 1` puts every row into its own row group, so every row is
-- combined on its own.
-- The ORC column statistics are specified in https://orc.apache.org/specification/ORCv1/
-- ("Column Statistics"): a string column carries either an exact `minimum` (field 1 of
-- `StringStatistics`) / `maximum` (field 2), or a truncated `lowerBound` (field 4) / `upperBound`
-- (field 5); the `sum` of an integer column (field 3 of `IntegerStatistics`) and of a decimal
-- column (field 3 of `DecimalStatistics`) is left out when it does not fit the type.
-- A reader treats an exact extremum and a bound alike and never looks at the sums, so the combined
-- statistics are not visible in a decoded row. The test therefore counts, in the bytes of the
-- written file, the *whole* `ColumnStatistics` message that the writer chose for each level. The
-- message carries its own length, so a message that gained, lost or changed any field - a retained,
-- stale, wrapped or zero `sum`, or a bound in place of an exact extremum - does not match the
-- pattern any more and the count drops to 0.

SET engine_file_truncate_on_insert = 1;
SET output_format_orc_row_index_stride = 1;  -- one row group per row, so every row is merged on its own
SET output_format_orc_string_as_string = 1;  -- ORC `string` (carries the bounds), not `binary`
SET output_format_orc_compression_method = 'none';  -- the statistics stay readable in the file
SET output_format_orc_writer_time_zone_name = 'GMT';
SET input_format_orc_reader_time_zone_name = 'GMT';
SET input_format_orc_filter_push_down = 1;  -- the merged statistics decide what is skipped
SET max_insert_threads = 1, max_threads = 1;  -- one stripe, rows in the order of `n`

-- i: 2^62 twice overflows the Int64 sum of the stripe, so neither the stripe nor the file carries a
--    sum of the column.
-- s: the values longer than the 1024-byte limit of the statistics get the truncated bounds
--    'a' x 1024 and 'a' x 1023 || 'b'; rows 3 and 4 are exactly equal to those two bounds, which
--    turns the combined lower resp. upper bound into an exact minimum resp. maximum.
-- d: 10^38-1 twice overflows the Int128 sum of the decimal column.
-- t: all five values are in the same millisecond, and row 2 has fewer nanoseconds than row 1, so
--    the nanoseconds of the minimum and of the maximum are combined separately from the seconds.
INSERT INTO FUNCTION file(currentDatabase() || '_06200.orc', ORC)
SELECT
    [4611686018427387904, 4611686018427387904, 1, 1, 1][n]::Int64 AS i,
    [repeat('a', 2000), repeat('a', 2000), repeat('a', 1024), repeat('a', 1023) || 'b', repeat('a', 1025)][n] AS s,
    [toDecimal128(1, 0),
     toDecimal128(2, 0),
     toDecimal128('99999999999999999999999999999999999999', 0),
     toDecimal128('99999999999999999999999999999999999999', 0),
     toDecimal128(5, 0)][n] AS d,
    fromUnixTimestamp64Nano(1577836800000000000 + [2, 1, 3, 4, 5][n], 'GMT') AS t
FROM (SELECT number + 1 AS n FROM numbers(5))
ORDER BY n;

-- The complete `ColumnStatistics` message of each column, at the level of one row group and at the
-- two combined levels. A message is embedded with the protobuf tag of the field that holds it and
-- its length: field 2 of `RowIndexEntry` (`0x12`) for a row group, field 1 of `Metadata` (`0x0a`)
-- for a stripe and field 7 of `Footer` (`0x3a`) for the file. Inside a message, `0x08` is
-- `numberOfValues`, `0x12` / `0x22` / `0x32` are `intStatistics` / `stringStatistics` /
-- `decimalStatistics`, and `0x50 0x00` is `hasNull = false`. Integers are zigzag varints:
-- `80 80 80 80 80 80 80 80 80 01` is 2^62, `c2 6e` is 7073 and `a0 1f` is 2000.
WITH
    -- `i` of one of the two rows that hold 2^62: minimum = maximum = sum = 2^62.
    unhex('1227' || '0801' || '1221'
          || '08' || '80808080808080808001' || '10' || '80808080808080808001'
          || '18' || '80808080808080808001' || '5000') AS i_row,
    -- `i` combined: five values, minimum 1, maximum 2^62, and no `sum` at all, because
    -- 2^62 + 2^62 does not fit Int64.
    unhex('0805' || '120D' || '0802' || '10' || '80808080808080808001' || '5000') AS i_merged,
    -- `s` of one of the two 2000-byte rows: only the truncated `lowerBound` and `upperBound`,
    -- and the total length 2000.
    unhex('1290100801228910' || '18A01F' || '228008') || repeat('a', 1024)
        || unhex('2A8008') || repeat('a', 1023) || 'b' || unhex('5000') AS s_row,
    -- `s` combined: the exact `minimum` and `maximum`, because rows 3 and 4 are equal to the two
    -- bounds, and the total length 7073 = 2000 + 2000 + 1024 + 1024 + 1025.
    unhex('0805228910' || '0A8008') || repeat('a', 1024)
        || unhex('128008') || repeat('a', 1023) || 'b' || unhex('18C26E') || unhex('5000') AS s_merged,
    -- `d` of one of the two rows that hold 10^38-1: minimum = maximum = sum = 10^38-1, as text.
    unhex('127E' || '0801' || '3278' || '0A26') || repeat('9', 38)
        || unhex('1226') || repeat('9', 38) || unhex('1A26') || repeat('9', 38)
        || unhex('5000') AS d_row,
    -- `d` combined: five values, minimum 1, maximum 10^38-1, and no `sum`, because the Int128 sum
    -- of the decimal column overflows.
    unhex('0805' || '322B' || '0A01') || '1' || unhex('1226') || repeat('9', 38)
        || unhex('5000') AS d_merged
SELECT
    countSubstrings(raw_blob, i_row) AS i_row_groups,          -- 2
    countSubstrings(raw_blob, unhex('0A13') || i_merged) AS i_stripe,
    countSubstrings(raw_blob, unhex('3A13') || i_merged) AS i_file,
    countSubstrings(raw_blob, s_row) AS s_row_groups,          -- 2
    countSubstrings(raw_blob, unhex('0A9010') || s_merged) AS s_stripe,
    countSubstrings(raw_blob, unhex('3A9010') || s_merged) AS s_file,
    countSubstrings(raw_blob, d_row) AS d_row_groups,          -- 2
    countSubstrings(raw_blob, unhex('0A31') || d_merged) AS d_stripe,
    countSubstrings(raw_blob, unhex('3A31') || d_merged) AS d_file
FROM file(currentDatabase() || '_06200.orc', RawBLOB);

-- Every row and every value comes back, so nothing in the merged statistics made the reader skip a
-- row group or a stripe. The sum of `i` is taken in Int128 because it does not fit Int64.
SELECT count(), sum(i::Int128), min(i), max(i) FROM file(currentDatabase() || '_06200.orc', ORC);
SELECT min(s) = repeat('a', 1024), max(s) = repeat('a', 1023) || 'b' FROM file(currentDatabase() || '_06200.orc', ORC);
SELECT min(d), max(d) FROM file(currentDatabase() || '_06200.orc', ORC);
-- The read column is a `DateTime64(9)` without a time zone, so the two instants are rendered in
-- GMT explicitly and the result does not depend on the time zone of the session.
SELECT toString(min(t), 'GMT'), toString(max(t), 'GMT') FROM file(currentDatabase() || '_06200.orc', ORC);

-- A value that is exactly a combined extremum still has to be found, and a value outside the
-- combined extrema matches no row.
SELECT count() FROM file(currentDatabase() || '_06200.orc', ORC) WHERE s = repeat('a', 1024);
SELECT count() FROM file(currentDatabase() || '_06200.orc', ORC) WHERE s = repeat('a', 1023) || 'b';
SELECT count() FROM file(currentDatabase() || '_06200.orc', ORC)
WHERE d = toDecimal128('99999999999999999999999999999999999999', 0);
SELECT count() FROM file(currentDatabase() || '_06200.orc', ORC)
WHERE t = fromUnixTimestamp64Nano(1577836800000000001, 'GMT');
SELECT count() FROM file(currentDatabase() || '_06200.orc', ORC) WHERE s = repeat('b', 2000);
SELECT count() FROM file(currentDatabase() || '_06200.orc', ORC) WHERE i = 0;
