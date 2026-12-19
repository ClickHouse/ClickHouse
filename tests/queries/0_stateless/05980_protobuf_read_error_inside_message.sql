-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not in the fasttest build.

-- A read that fails inside a message must fail the query with that read error. The zstd frame holds
-- (the start of) a message, and the bytes after the frame are not a zstd frame, so the second read of the buffer fails.

SET format_schema_source = 'string';
SET format_schema = 'syntax = "proto3"; message M { string s = 1; }';
SET format_schema_message_name = 'M';

-- ProtobufSingle: the frame holds the whole message s = 'hello'.
INSERT INTO FUNCTION file(currentDatabase() || '_single.bin', 'RawBLOB', 'x String', 'none')
SELECT unhex('28b52ffd24073900000a0568656c6c6f24dae8ab') SETTINGS engine_file_truncate_on_insert = 1;
SELECT * FROM file(currentDatabase() || '_single.bin', 'ProtobufSingle', 's String', 'zstd');

INSERT INTO FUNCTION file(currentDatabase() || '_single.bin', 'RawBLOB', 'x String', 'none')
SELECT unhex('28b52ffd24073900000a0568656c6c6f24dae8abdeadbeef') SETTINGS engine_file_truncate_on_insert = 1;
SELECT * FROM file(currentDatabase() || '_single.bin', 'ProtobufSingle', 's String', 'zstd'); -- { serverError ZSTD_DECODER_FAILED }

-- Protobuf: the whole length-delimited message, then only its length, key and the first two bytes of the string.
INSERT INTO FUNCTION file(currentDatabase() || '_delimited.bin', 'RawBLOB', 'x String', 'none')
SELECT unhex('28b52ffd2408410000070a0568656c6c6f7acc8c6b') SETTINGS engine_file_truncate_on_insert = 1;
SELECT * FROM file(currentDatabase() || '_delimited.bin', 'Protobuf', 's String', 'zstd');

INSERT INTO FUNCTION file(currentDatabase() || '_delimited.bin', 'RawBLOB', 'x String', 'none')
SELECT unhex('28b52ffd2405290000070a056865a9d68466deadbeef') SETTINGS engine_file_truncate_on_insert = 1;
SELECT * FROM file(currentDatabase() || '_delimited.bin', 'Protobuf', 's String', 'zstd'); -- { serverError ZSTD_DECODER_FAILED }
