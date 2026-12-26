-- A part without the text index computes the predicate from the column. If the column is missing in the part and has a
-- stateful default, the default must see all rows of the part, so no condition may run before the predicate.

SET max_threads = 1, max_block_size = 65536;
SET optimize_move_to_prewhere = 1, allow_reorder_prewhere_conditions = 1, enable_multiple_prewhere_read_steps = 1;
SET use_skip_indexes = 1;
SET max_rows_to_read = 0; -- the limit disables `use_skip_indexes_on_data_read`
SET use_query_condition_cache = 0, use_statistics = 0;

DROP TABLE IF EXISTS tab;

-- The number of rows in a granule is even, so the parity of a row number is the same in the part and in a block of it.
-- The conditions are ordered by the column sizes, which compact parts do not have.
CREATE TABLE tab (id UInt64, k UInt8)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 64, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;

SYSTEM STOP MERGES tab;

INSERT INTO tab SELECT number, number % 2 FROM numbers(1000);

ALTER TABLE tab ADD COLUMN s String DEFAULT if(rowNumberInAllBlocks() % 2 = 0, 'even', 'odd');
ALTER TABLE tab ADD COLUMN from_s String DEFAULT concat(s, ' word');
ALTER TABLE tab ADD INDEX idx_s (s) TYPE text(tokenizer = splitByNonAlpha);
ALTER TABLE tab ADD INDEX idx_from_s (from_s) TYPE text(tokenizer = splitByNonAlpha);

-- The column is larger than `k`, so without the default the condition on `k` would run first in the first part.
INSERT INTO tab (id, k, s)
SELECT number + 1000, number % 2, concat(if(number % 4 < 2, 'even ', 'odd '), hex(sipHash128(number))) FROM numbers(1000);

-- All 250 rows are from the second part.
SELECT 'default', count(), min(id) FROM tab WHERE hasToken(s, 'even') AND k = 1
SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'default', count(), min(id) FROM tab WHERE hasToken(s, 'even') AND k = 1
SETTINGS query_plan_direct_read_from_text_index = 1, use_skip_indexes_on_data_read = 0;
SELECT 'default', count(), min(id) FROM tab WHERE hasToken(s, 'even') AND k = 1
SETTINGS query_plan_direct_read_from_text_index = 1, use_skip_indexes_on_data_read = 1;

SELECT 'default of default', count(), min(id) FROM tab WHERE hasToken(from_s, 'even') AND k = 1
SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT 'default of default', count(), min(id) FROM tab WHERE hasToken(from_s, 'even') AND k = 1
SETTINGS query_plan_direct_read_from_text_index = 1, use_skip_indexes_on_data_read = 0;
SELECT 'default of default', count(), min(id) FROM tab WHERE hasToken(from_s, 'even') AND k = 1
SETTINGS query_plan_direct_read_from_text_index = 1, use_skip_indexes_on_data_read = 1;

DROP TABLE tab;
