#!/usr/bin/env bash

# A part whose `columns.txt` drops an alternative of a `Variant` column shifts the discriminators, so
# a subcolumn reads fewer values than they reference: red if this is a logical error (aborts debug builds).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKING_DIR="${CLICKHOUSE_TMP}/06415_variant_subcolumn_removed_alternative_corrupted_data"
rm -rf "${WORKING_DIR}"
mkdir -p "${WORKING_DIR}"

${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --multiquery -q "
    CREATE TABLE t (k UInt64, v Variant(String, UInt32)) ENGINE = MergeTree ORDER BY k
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
    INSERT INTO t SELECT number, if(number % 5, concat('s', toString(number))::Variant(String, UInt32), number::UInt32::Variant(String, UInt32)) FROM numbers(10);
    ALTER TABLE t DETACH PARTITION ID 'all';
    ALTER TABLE t DROP COLUMN v;
    ALTER TABLE t ADD COLUMN v Variant(UInt32);
" </dev/null

sed -i 's/Variant(String, UInt32)/Variant(UInt32)/' "$(find "${WORKING_DIR}" -path '*/detached/*' -name columns.txt)"

${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --multiquery -q "
    ALTER TABLE t ATTACH PARTITION ID 'all';
    SELECT v.UInt32 FROM t FORMAT Null;
" </dev/null 2>&1 | grep -o -m1 'CORRUPTED_DATA'

rm -rf "${WORKING_DIR}"
