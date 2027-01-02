-- When the rows of the JSON formats are only counted, the end of a row is found 64 bytes at a time, starting from
-- a string that is not at the beginning of the row. Every case is written 64 times, with one more byte before it
-- every time, so that each of its bytes is at every position of a block. The next row follows without a delimiter,
-- so that an end of a row in a wrong place changes the number of rows. Every file has 128 rows.

SET engine_file_truncate_on_insert = 1, use_cache_for_count_from_files = 0, input_format_parallel_parsing = 0, enable_parallel_replicas = 0;

DROP VIEW IF EXISTS rows_in_files;
DROP TABLE IF EXISTS cases;

CREATE TABLE cases (name String, value String) ENGINE = Memory;
INSERT INTO cases SELECT c.1, c.2 FROM
(
    SELECT arrayJoin([
        ('brackets_in_string', $$"}]{["$$),
        ('one_backslash', $$"\"}]"$$),
        ('two_backslashes', $$"\\"$$),
        ('three_backslashes', $$"\\\"}]"$$),
        ('four_backslashes', $$"\\\\"$$),
        ('nested_objects', $${"a":{"b":{"c":{}}}}$$),
        ('nested_arrays', $$[[[[1]]]]$$),
        ('empty_string', $$""$$),
        ('long_string', concat('"', repeat('z', 200), '"')),
        ('long_string_and_backslashes', concat('"', repeat('z', 200), $$\\"$$))]) AS c
);

INSERT INTO FUNCTION file(currentDatabase() || '_06580_object_{_partition_id}.json', RawBLOB, 's String') PARTITION BY extract(s, '"name":"(\\w+)')
SELECT arrayStringConcat(arrayMap(n -> concat('{"name":"', rightPad(name, 64, '.'), '","s":"', repeat('s', n), '","v":', value, '}{"v":1}'), range(64)))
FROM cases;

INSERT INTO FUNCTION file(currentDatabase() || '_06580_array_{_partition_id}.json', RawBLOB, 's String') PARTITION BY extract(s, '\\w+')
SELECT arrayStringConcat(arrayMap(n -> concat('["', rightPad(name, 64, '.'), '","', repeat('s', n), '",', value, ']["","",1]'), range(64)))
FROM cases;

-- Here a row is a value of an object, and it does not start right after its key.
INSERT INTO FUNCTION file(currentDatabase() || '_06580_value.json', RawBLOB, 's String')
SELECT concat('{', arrayStringConcat(arrayMap(n -> concat('"', rightPad(toString(n), 64, '.'), '": {"s":"', repeat('s', n), $$","v":{"a":"}\""}}$$), range(128)), ','), '}');

CREATE VIEW rows_in_files AS
SELECT extract(_file, '_06580_(\\w+)') AS file, count() AS rows
FROM file(currentDatabase() || '_06580_object_*.json', JSONEachRow, 'name String, s String, v String') GROUP BY file
UNION ALL
SELECT extract(_file, '_06580_(\\w+)') AS file, count() AS rows
FROM file(currentDatabase() || '_06580_array_*.json', JSONCompactEachRow, 'name String, s String, v String') GROUP BY file
UNION ALL
SELECT extract(_file, '_06580_(\\w+)') AS file, count() AS rows
FROM file(currentDatabase() || '_06580_value.json', JSONObjectEachRow, 's String, v String') GROUP BY file;

SELECT 'Counted';
SELECT * FROM rows_in_files ORDER BY file SETTINGS optimize_count_from_files = 1;
SELECT 'Counted, a row does not fit into the buffer';
SELECT * FROM rows_in_files ORDER BY file SETTINGS optimize_count_from_files = 1, storage_file_read_method = 'pread', max_read_buffer_size = 100;
SELECT 'Parsed';
SELECT * FROM rows_in_files ORDER BY file SETTINGS optimize_count_from_files = 0;

INSERT INTO FUNCTION file(currentDatabase() || '_06580_unfinished.json', RawBLOB, 's String') SELECT concat('{"v":[', repeat('{"a":"b"},', 20));
SELECT count() FROM file(currentDatabase() || '_06580_unfinished.json', JSONEachRow, 'v String') SETTINGS optimize_count_from_files = 1; -- { serverError INCORRECT_DATA }

DROP VIEW rows_in_files;
DROP TABLE cases;
