-- A `String` value can start with the bytes of a UTF-16 byte order mark. By default, such input must be read as is.

SELECT 'TSV', groupArray(hex(s)) FROM format('TSV', 's String', '\xFF\xFEAB\nrow2\nrow3\n');
SELECT 'TSV', groupArray(hex(s)) FROM format('TSV', 's String', '\xFE\xFFAB\nrow2\nrow3\n');
SELECT 'LineAsString', groupArray(hex(s)) FROM format('LineAsString', 's String', '\xFF\xFEAB\nrow2\nrow3\n');
SELECT 'LineAsString', groupArray(hex(s)) FROM format('LineAsString', 's String', '\xFE\xFFAB\nrow2\nrow3\n');
SELECT 'TSVRaw', groupArray(hex(s)) FROM format('TSVRaw', 's String', '\xFF\xFEAB\nrow2\nrow3\n');
SELECT 'TSVRaw', groupArray(hex(s)) FROM format('TSVRaw', 's String', '\xFE\xFFAB\nrow2\nrow3\n');
SELECT 'CustomSeparated', groupArray(hex(s)) FROM format('CustomSeparated', 's String', '\xFF\xFEAB\nrow2\nrow3\n');
SELECT 'CustomSeparated', groupArray(hex(s)) FROM format('CustomSeparated', 's String', '\xFE\xFFAB\nrow2\nrow3\n');

-- The output of ClickHouse can be read back.
INSERT INTO FUNCTION file(currentDatabase() || '_06505.tsv', 'TSV', 's String, n UInt64')
SELECT ['\xFF\xFE', '\0\t\n\\', 'abc'][number + 1], number FROM numbers(3) ORDER BY number
SETTINGS engine_file_truncate_on_insert = 1;

SELECT 'given structure', hex(s), n FROM file(currentDatabase() || '_06505.tsv', 'TSV', 's String, n UInt64') ORDER BY n;
SELECT 'inferred structure', hex(c1), c2 FROM file(currentDatabase() || '_06505.tsv', 'TSV') ORDER BY c2;

-- The conversion can be enabled.
SELECT 'LineAsString', groupArray(hex(s)) FROM format('LineAsString', 's String', '\xFF\xFEAB\nrow2\nrow3\n') SETTINGS input_format_detect_utf_bom = 1;
SELECT 'TSV', s, n FROM format('TSV', 's String, n UInt64', '\xFF\xFEa\0\t\01\0\n\0b\0\t\02\0\n\0') ORDER BY n SETTINGS input_format_detect_utf_bom = 1;
