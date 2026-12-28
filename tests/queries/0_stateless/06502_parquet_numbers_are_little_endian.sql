-- The numbers in a file are little-endian on every platform. Reading the file back on the platform that wrote it
-- does not show that, so look for the bytes. The second row is neither the minimum nor the maximum.
INSERT INTO FUNCTION file(currentDatabase() || '_le.parquet')
SELECT toInt128(i) AS i, f FROM values('i String, f Float64',
    ('0', 1 / 3),
    ('21345817372864405881847059188222722561', pi()),
    ('2', 10 / 3))
SETTINGS engine_file_truncate_on_insert = 1,
    output_format_parquet_compression_method = 'none',
    output_format_parquet_use_alp_encoding = 1;

SELECT
    position(file, unhex('0102030405060708090A0B0C0D0E0F10')) > 0,
    position(file, unhex('182D4454FB210940')) > 0
FROM file(currentDatabase() || '_le.parquet', RawBLOB, 'file String');

SELECT i, f FROM file(currentDatabase() || '_le.parquet', Parquet, 'i Int128, f Float64') ORDER BY f;
