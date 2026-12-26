-- Tags: atomic-database
-- https://github.com/ClickHouse/ClickHouse/issues/143778
-- A refresh of an incremental refreshable materialized view fails when a time limit with `timeout_overflow_mode = 'break'`
-- stops the query after the read of the source came to its end, and the next refresh reads the same rows again.

CREATE TABLE src_06356 (x UInt64)
ENGINE = MergeTree ORDER BY x
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

CREATE TABLE tgt_06356 (x UInt64) ENGINE = MergeTree ORDER BY x;

INSERT INTO src_06356 VALUES (7);

CREATE MATERIALIZED VIEW mv_06356
    REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL
    TO tgt_06356 EMPTY
    AS SELECT sum(x) + if(sum(x) = 7, sleepEachRow(2.5), 0) AS x FROM src_06356
    SETTINGS max_execution_time = 2, timeout_overflow_mode = 'break', max_threads = 1, short_circuit_function_evaluation = 'force_enable';

SYSTEM REFRESH VIEW mv_06356;
SYSTEM WAIT VIEW mv_06356; -- { serverError REFRESH_FAILED }

SELECT count(), sum(x) FROM tgt_06356;

INSERT INTO src_06356 VALUES (1);

SYSTEM REFRESH VIEW mv_06356;
SYSTEM WAIT VIEW mv_06356;

SELECT count(), sum(x) FROM tgt_06356;
