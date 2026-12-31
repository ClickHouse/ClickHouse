-- A read that fails inside a DateTime64 or a Time64 value must fail the query with that read error.
-- The zstd frame ends inside the value. It is followed by a frame with the rest of the row, or by bytes that are not a zstd frame.

SET input_format_parallel_parsing = 0; -- The parser must read the file itself, not a segment that is already in memory.
SET date_time_input_format = 'basic'; -- 'best_effort' uses another reader for DateTime64.

INSERT INTO FUNCTION file(currentDatabase() || '_datetime64_good.json', 'RawBLOB', 's String', 'zstd') SELECT '{"c":"2020-01-02 03' SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_datetime64_good.json', 'RawBLOB', 's String', 'zstd') SELECT ':04:05.678"}' SETTINGS engine_file_truncate_on_insert = 0;
INSERT INTO FUNCTION file(currentDatabase() || '_datetime64_bad.json', 'RawBLOB', 's String', 'zstd') SELECT '{"c":"2020-01-02 03' SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_datetime64_bad.json', 'RawBLOB', 's String', 'none') SELECT 'not a zstd frame' SETTINGS engine_file_truncate_on_insert = 0;

INSERT INTO FUNCTION file(currentDatabase() || '_time64_good.json', 'RawBLOB', 's String', 'zstd') SELECT '{"c":"12:34' SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_time64_good.json', 'RawBLOB', 's String', 'zstd') SELECT ':56.789"}' SETTINGS engine_file_truncate_on_insert = 0;
INSERT INTO FUNCTION file(currentDatabase() || '_time64_bad.json', 'RawBLOB', 's String', 'zstd') SELECT '{"c":"12:34' SETTINGS engine_file_truncate_on_insert = 1;
INSERT INTO FUNCTION file(currentDatabase() || '_time64_bad.json', 'RawBLOB', 's String', 'none') SELECT 'not a zstd frame' SETTINGS engine_file_truncate_on_insert = 0;

SELECT * FROM file(currentDatabase() || '_datetime64_good.json', 'JSONEachRow', 'c DateTime64(3, ''UTC'')', 'zstd');
SELECT * FROM file(currentDatabase() || '_datetime64_bad.json', 'JSONEachRow', 'c DateTime64(3, ''UTC'')', 'zstd'); -- { serverError ZSTD_DECODER_FAILED }
SELECT * FROM file(currentDatabase() || '_time64_good.json', 'JSONEachRow', 'c Time64(3)', 'zstd');
SELECT * FROM file(currentDatabase() || '_time64_bad.json', 'JSONEachRow', 'c Time64(3)', 'zstd'); -- { serverError ZSTD_DECODER_FAILED }

-- The JSON format reads through PeekableReadBuffer.
SELECT * FROM file(currentDatabase() || '_datetime64_good.json', 'JSON', 'c DateTime64(3, ''UTC'')', 'zstd');
SELECT * FROM file(currentDatabase() || '_datetime64_bad.json', 'JSON', 'c DateTime64(3, ''UTC'')', 'zstd'); -- { serverError ZSTD_DECODER_FAILED }
SELECT * FROM file(currentDatabase() || '_time64_good.json', 'JSON', 'c Time64(3)', 'zstd');
SELECT * FROM file(currentDatabase() || '_time64_bad.json', 'JSON', 'c Time64(3)', 'zstd'); -- { serverError ZSTD_DECODER_FAILED }
