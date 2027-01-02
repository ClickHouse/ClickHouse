-- Tags: no-fasttest, no-msan
-- Tag no-fasttest, no-msan: the Vortex format is not included in the fast test and MSan builds

-- The filter is not pushed into the scan before a default that depends on the rows of its block.
INSERT INTO FUNCTION file(currentDatabase() || '_06391.vortex') SELECT number AS id FROM numbers(4) SETTINGS engine_file_truncate_on_insert = 1;
SELECT groupArray((id, d)) FROM file(currentDatabase() || '_06391.vortex', Vortex, 'id UInt64, d UInt64 DEFAULT rowNumberInBlock()')
WHERE id > 0 SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 0, max_threads = 1;
SELECT groupArray((id, d)) FROM file(currentDatabase() || '_06391.vortex', Vortex, 'id UInt64, d UInt64 DEFAULT rowNumberInBlock()')
WHERE id > 0 SETTINGS optimize_move_to_prewhere = 0, input_format_vortex_filter_push_down = 1, max_threads = 1;
