#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

# A local process isolates the replay counter from other tests.
local_engine="Merge""Tree"
$CLICKHOUSE_LOCAL --multiquery <<SQL
CREATE TABLE t (id UInt64, payload String) ENGINE = ${local_engine} ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
         min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
         enable_row_mask_update_coalescing = 0, enable_row_mask_typed_set_union = 1,
         count_affected_rows_in_mutations = 1;
INSERT INTO t SELECT number, toString(number) FROM numbers(16);
ALTER TABLE t UPDATE _row_exists = 0 WHERE id IN (1, 8) SETTINGS mutations_sync = 2;

-- Rows 1 and 8 are already masked. Row 3 belongs to the first command only.
ALTER TABLE t
    UPDATE _row_exists = 0 WHERE id IN (1, 2, 3),
    UPDATE _row_exists = 0 WHERE id IN (3, 4, 8),
    UPDATE _row_exists = 0 WHERE id IN (4, 8)
    SETTINGS mutations_sync = 2;

SELECT affected_rows FROM system.mutations WHERE database = currentDatabase() AND table = 't'
ORDER BY block_numbers.number[1], command;
SELECT count(), countIf(payload != toString(id) OR id != _part_offset), arraySort(groupArrayIf(id, _row_exists = 0))
FROM t SETTINGS apply_deleted_mask = 0;
SELECT sumIf(value, event = 'RowMaskReadySubquerySetUnionBatches'),
       sumIf(value, event = 'RowMaskReadySubquerySetUnionReplayRows')
FROM system.events;

-- The last command needs a variable-size column. Replay the first two on the full block.
ALTER TABLE t
    UPDATE _row_exists = 0 WHERE id IN (5, 6),
    UPDATE _row_exists = 0 WHERE id IN (6, 7),
    UPDATE _row_exists = 0 WHERE payload = '15'
    SETTINGS mutations_sync = 2;
SELECT arraySort(groupArrayIf(id, _row_exists = 0)) FROM t SETTINGS apply_deleted_mask = 0;
SELECT sumIf(value, event = 'RowMaskReadySubquerySetUnionBatches'),
       sumIf(value, event = 'RowMaskReadySubquerySetUnionReplayRows')
FROM system.events;
SQL
