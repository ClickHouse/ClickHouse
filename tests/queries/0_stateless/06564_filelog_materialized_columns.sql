-- `MATERIALIZED` columns are calculated when a `FileLog` table is read directly.

SET stream_like_engine_allow_direct_select = 1;

INSERT INTO FUNCTION file(currentDatabase() || '_06564/rows.jsonl', 'JSONEachRow', 'k UInt64, t Tuple(a UInt64)')
SELECT number + 1, tuple((number + 1) * 10) FROM numbers(2) ORDER BY number
SETTINGS engine_file_truncate_on_insert = 1;

-- Every table reads the records once.
CREATE TABLE like_virtual (k UInt64, _offset String MATERIALIZED toString(k + 100)) ENGINE = FileLog(currentDatabase() || '_06564/rows.jsonl', 'JSONEachRow');
SELECT k, _offset, _filename FROM like_virtual ORDER BY k;

CREATE TABLE chained (k UInt64, t Tuple(a UInt64), c UInt8 MATERIALIZED 7, m UInt64 MATERIALIZED t.a + c) ENGINE = FileLog(currentDatabase() || '_06564/rows.jsonl', 'JSONEachRow');
SELECT k, m FROM chained ORDER BY k;

CREATE TABLE only_count (k UInt64, m UInt8 MATERIALIZED 1) ENGINE = FileLog(currentDatabase() || '_06564/rows.jsonl', 'JSONEachRow');
SELECT count() FROM only_count;

-- The records are read again after an expression throws.
CREATE TABLE throwing (k UInt64, m UInt8 MATERIALIZED throwIf(k = 2)) ENGINE = FileLog(currentDatabase() || '_06564/rows.jsonl', 'JSONEachRow');
SELECT k, m FROM throwing ORDER BY k; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT k FROM throwing ORDER BY k;

-- With `max_block_size = 1` every record is a chunk of its own. The expressions are prepared once for all chunks.
CREATE TABLE chunks (k UInt64, n UInt64 MATERIALIZED rowNumberInAllBlocks()) ENGINE = FileLog(currentDatabase() || '_06564/rows.jsonl', 'JSONEachRow') SETTINGS max_block_size = 1;
SELECT k, n FROM chunks ORDER BY k;

-- Only the chunk that failed is read again.
CREATE TABLE throwing_later (k UInt64, m UInt8 MATERIALIZED throwIf(k = 2)) ENGINE = FileLog(currentDatabase() || '_06564/rows.jsonl', 'JSONEachRow') SETTINGS max_block_size = 1;
SELECT k, m FROM throwing_later ORDER BY k; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
SELECT k FROM throwing_later ORDER BY k;

DROP TABLE like_virtual, chained, only_count, throwing, chunks, throwing_later;
