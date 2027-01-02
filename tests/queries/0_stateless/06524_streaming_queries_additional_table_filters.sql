-- Tags: no-parallel-replicas
-- A `STREAM` read applies the row policy, then `additional_table_filters`, then `PREWHERE`, each to the rows that passed the ones before it.

SET enable_streaming_queries = 1;
SET enable_analyzer = 1;
SET query_plan_enable_optimizations = 1;
SET optimize_move_to_prewhere = 1;
SET query_plan_optimize_prewhere = 1;
SET enable_multiple_prewhere_read_steps = 0;
-- Without short-circuit evaluation, a condition that is merged into an earlier filter runs on the rows that the filter removes.
SET short_circuit_function_evaluation = 'disable';

DROP TABLE IF EXISTS t_stream_filters;

CREATE TABLE t_stream_filters
(
    id UInt64, owner String, value String,
    PROJECTION commit_order (SELECT *, _block_number, _block_offset ORDER BY _block_number, _block_offset)
)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, allow_commit_order_projection = 1;

-- Each filter removes rows: 50 of the 100 rows are visible, and 25 of them have the value 1.
INSERT INTO t_stream_filters SELECT number, if(number % 2, 'other', 'me'), multiIf(number % 2, 'HIDDEN', number % 4, '2', '1') FROM numbers(100);
ALTER TABLE t_stream_filters MATERIALIZE PROJECTION commit_order SETTINGS mutations_sync = 2;

SELECT 'additional_table_filters, PREWHERE';
SELECT count() FROM t_stream_filters STREAM BOUNDED PREWHERE toUInt64(value) = 1
SETTINGS additional_table_filters = {'t_stream_filters': 'owner = \'me\''}, query_plan_merge_filters = 1, optimize_use_projections = 0;
SELECT count() FROM t_stream_filters STREAM BOUNDED PREWHERE toUInt64(value) = 1
SETTINGS additional_table_filters = {'t_stream_filters': 'owner = \'me\''}, query_plan_merge_filters = 0, optimize_use_projections = 1;

DROP ROW POLICY IF EXISTS p_stream_filters ON t_stream_filters;
CREATE ROW POLICY p_stream_filters ON t_stream_filters USING owner = 'me' TO ALL;

SELECT 'row policy, PREWHERE';
SELECT count() FROM t_stream_filters STREAM BOUNDED PREWHERE toUInt64(value) = 1
SETTINGS query_plan_merge_filters = 1, optimize_use_projections = 0;
SELECT count() FROM t_stream_filters STREAM BOUNDED PREWHERE toUInt64(value) = 1
SETTINGS query_plan_merge_filters = 0, optimize_use_projections = 1;

SELECT 'row policy, additional_table_filters';
SELECT count() FROM t_stream_filters STREAM BOUNDED
SETTINGS additional_table_filters = {'t_stream_filters': 'toUInt64(value) = 1'}, query_plan_merge_filters = 1, optimize_use_projections = 0;
SELECT count() FROM t_stream_filters STREAM BOUNDED
SETTINGS additional_table_filters = {'t_stream_filters': 'toUInt64(value) = 1'}, query_plan_merge_filters = 0, optimize_use_projections = 1;

DROP ROW POLICY p_stream_filters ON t_stream_filters;
DROP TABLE t_stream_filters;
