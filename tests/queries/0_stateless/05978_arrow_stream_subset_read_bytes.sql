-- Tags: no-fasttest
-- no-fasttest: Arrow format is not available in fasttest builds

-- One record batch whose last column is 4 MB, larger than any read buffer, so reading only `x` skips `s` with a seek
-- past the end of the read buffer.
INSERT INTO FUNCTION file(currentDatabase() || '_05978.arrows', ArrowStream)
    SELECT number AS x, repeat('abcd', 1000000) AS s FROM numbers(1)
    SETTINGS output_format_arrow_compression_method = 'none', engine_file_truncate_on_insert = 1;

SELECT x FROM file(currentDatabase() || '_05978.arrows', ArrowStream, 'x UInt64, s String')
    SETTINGS log_comment = '05978_subset_read';

SYSTEM FLUSH LOGS query_log;
SELECT read_bytes BETWEEN 4000000 AND 4001000 FROM system.query_log
WHERE event_date >= yesterday() AND current_database = currentDatabase()
    AND log_comment = '05978_subset_read' AND type = 'QueryFinish';
