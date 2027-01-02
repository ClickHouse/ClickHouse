-- A `FileLog` table without ordinary columns returns a row for every record.

SET stream_like_engine_allow_direct_select = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06571/rows.jsonl', 'JSONEachRow', 'e UInt8')
SELECT number + 1 FROM numbers(2) ORDER BY number
SETTINGS engine_file_truncate_on_insert = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06571/rows.tsv', 'TSV', 's String')
SELECT ['1', 'x', '3'][number + 1] FROM numbers(3) ORDER BY number
SETTINGS engine_file_truncate_on_insert = 1;

CREATE TABLE no_ordinary (e UInt8 EPHEMERAL, m UInt8 MATERIALIZED 1) ENGINE = FileLog(currentDatabase() || '_06571/rows.jsonl', 'JSONEachRow');
SELECT _offset, _filename FROM no_ordinary ORDER BY _offset;

-- The second record is broken.
CREATE TABLE stream (e UInt8 EPHEMERAL, m UInt8 MATERIALIZED 1) ENGINE = FileLog(currentDatabase() || '_06571/rows.tsv', 'TSV') SETTINGS handle_error_mode = 'stream';
SELECT _offset, _raw_record, _error IS NULL FROM stream ORDER BY _offset;

-- With an ordinary column, only that one is parsed: the field goes into `s`, not into `e`.
CREATE TABLE ordinary (e UInt8 EPHEMERAL, s String) ENGINE = FileLog(currentDatabase() || '_06571/rows.tsv', 'TSV');
SELECT s FROM ordinary ORDER BY _offset;

DROP TABLE no_ordinary, stream, ordinary;
