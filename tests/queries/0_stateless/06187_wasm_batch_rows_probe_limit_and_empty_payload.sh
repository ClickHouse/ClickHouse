#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: the WebAssembly UDF engine is not built in the fast test.
# Tag no-msan: the WebAssembly engine is not instrumented under Memory Sanitizer.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `webassembly_udf_input_split_memory_ratio`
# (docs/reference/settings/session-settings/webassembly-udf.mdx) gives one call's serialized input
# that fraction of the module's linear memory, and an `ABI BUFFERED_V1` block is cut into calls
# whose serialized size stays inside that budget. The boundary is bracketed by probes that measure
# a candidate prefix exactly and read the next candidate off the marginal cost of a row. The three
# cases below are the degenerate ends of that walk: it runs out of probes, it has no size to walk
# against, and it lands on the budget to the byte. Each case observes the batch from SQL, because
# both guests report the row count of the batch a row arrived in once per row.

# WebAssembly modules and functions are server-wide, so the names carry the database to keep
# concurrent runs of this test apart.
MODULE_CSV="batch_rows_csv_${CLICKHOUSE_DATABASE}"
MODULE_RB="batch_rows_rb_${CLICKHOUSE_DATABASE}"
FUNC_CSV="wasm_batch_rows_csv_${CLICKHOUSE_DATABASE}"
FUNC_RB="wasm_batch_rows_rb_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "
DROP FUNCTION IF EXISTS ${FUNC_CSV};
DROP FUNCTION IF EXISTS ${FUNC_RB};
DELETE FROM system.webassembly_modules WHERE name = '${MODULE_CSV}';
DELETE FROM system.webassembly_modules WHERE name = '${MODULE_RB}';
"

${CLICKHOUSE_CLIENT} --query "INSERT INTO system.webassembly_modules (name, code) SELECT '${MODULE_CSV}', code FROM input('code String') FORMAT RawBlob" < "${CUR_DIR}"/wasm/batch_size_csv_abi.wasm
${CLICKHOUSE_CLIENT} --query "INSERT INTO system.webassembly_modules (name, code) SELECT '${MODULE_RB}', code FROM input('code String') FORMAT RawBlob" < "${CUR_DIR}"/wasm/text_split_abi.wasm

${CLICKHOUSE_CLIENT} --query "

SET webassembly_udf_max_fuel = 100000000;
-- The batch sizes below are the batches the budget allows, so the whole input has to reach the
-- function as one pipeline block: both settings are randomized and both decide how many rows a
-- call can be offered in the first place.
SET max_threads = 1;
SET max_block_size = 1000;
-- Split by serialized size rather than by a fixed row count.
SET webassembly_udf_max_input_block_size = 0;

CREATE OR REPLACE FUNCTION ${FUNC_CSV}
    LANGUAGE WASM ABI BUFFERED_V1 FROM '${MODULE_CSV}' :: 'get_block_size_csv'
    ARGUMENTS (value String) RETURNS UInt64
    SETTINGS serialization_format = 'CSV';

CREATE OR REPLACE FUNCTION ${FUNC_RB}
    LANGUAGE WASM ABI BUFFERED_V1 FROM '${MODULE_RB}' :: 'batch_row_count_row_binary'
    ARGUMENTS (x Tuple()) RETURNS Array(UInt32)
    SETTINGS serialization_format = 'RowBinary';

-- The module is linked with an explicit initial linear memory of 1048576 bytes, so the budget is
-- an exact number of bytes: 1048576 * 0.2 = 209715. A CSV row of one String column costs the
-- quoted value plus a newline, so a row of n characters costs n + 3.
--
-- The widths below are the case the probe limit is reached in: each row after the first is three
-- fifths of everything that follows it, so after measuring k rows the budget still free is between
-- one and two times the width of row k, and the row count extrapolated from the marginal cost
-- always lands one row past the candidate just measured. The first 24 rows cost 209715 bytes
-- together, exactly the budget, so no candidate ever overflows and the bracket never closes: the
-- walk climbs 1, 2, 3, ... until it runs out of its 24 probes, and the call carries the 24 rows it
-- measured rather than the 30 that the budget would also have held. The 6 rows left are empty and
-- take one more call.
SELECT 'the probe limit ends the walk at the rows it has measured',
       countIf(v != if(number < 24, 24, 6)) = 0,
       count() = 30
FROM (
    SELECT number,
           ${FUNC_CSV}(repeat('a', [83414, 47359, 29598, 18498, 11560, 7224, 4514, 2820, 1761,
                                    1100, 686, 428, 266, 165, 102, 63, 38, 23, 13, 7, 3, 1, 0, 0,
                                    0, 0, 0, 0, 0, 0][number + 1])) AS v
    FROM numbers(30)
)
SETTINGS webassembly_udf_input_split_memory_ratio = 0.2;

-- A Tuple() argument puts nothing on a RowBinary wire, so every prefix of the block measures zero
-- bytes. There is then no cost per row to extrapolate the next candidate from and no size for the
-- budget to bound, and the block stays whole however small the budget is.
SELECT 'an input with no serialized size is not split',
       countIf(v != 7) = 0,
       count() = 7
FROM (SELECT ${FUNC_RB}(materialize(tuple()))[1] AS v FROM numbers(7))
SETTINGS webassembly_udf_input_split_memory_ratio = 0.5;

-- 1048576 * 0.01 = 10485 bytes, and a row of 10482 characters costs exactly that, so the first
-- probe fills the budget to the byte and leaves nothing to extrapolate a second row from. A batch
-- is never taken below a single row, so that row is the boundary and it is passed on its own; the
-- 7 narrow rows after it take one more call.
SELECT 'a row that fills the budget exactly is a batch of one',
       countIf(v != if(number = 0, 1, 7)) = 0,
       count() = 8
FROM (SELECT number, ${FUNC_CSV}(repeat('a', if(number = 0, 10482, 1))) AS v FROM numbers(8))
SETTINGS webassembly_udf_input_split_memory_ratio = 0.01;

DROP FUNCTION ${FUNC_CSV};
DROP FUNCTION ${FUNC_RB};
"

${CLICKHOUSE_CLIENT} --query "
DELETE FROM system.webassembly_modules WHERE name = '${MODULE_CSV}';
DELETE FROM system.webassembly_modules WHERE name = '${MODULE_RB}';
"
