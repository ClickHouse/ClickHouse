#!/usr/bin/env bash

# The default expression that a part records for a column it does not store (see `freeze_column_defaults_on_alter`)
# is read from `serialization.json` of the part, where only its syntax is checked. The server records a constant,
# and the reader relies on the one row it gives. An expression that gives another number of rows (`arrayJoin`) is
# refused with an exception when the column is read; it used to be evaluated, and the reader took the first row
# of an empty column.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKING_DIR="${CLICKHOUSE_TMP}/06052_frozen_column_defaults_malformed_record"
rm -rf "${WORKING_DIR}"
mkdir -p "${WORKING_DIR}"

${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --multiquery -q "
    SET mutations_sync = 2, alter_sync = 2;
    CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x
    SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;
    INSERT INTO t VALUES (1);
    ALTER TABLE t ADD COLUMN y Nullable(UInt8) DEFAULT arrayUniq(emptyArrayUInt8());
    ALTER TABLE t MODIFY COLUMN y DEFAULT 7;
    SELECT 'recorded', * FROM t;
" </dev/null

# The expressions have the same length, so the size of the file that the checksums of the part record is kept.
find "${WORKING_DIR}" -name serialization.json -exec grep -l 'arrayUniq' {} + | while read -r file
do
    sed -i 's/arrayUniq(emptyArrayUInt8())/arrayJoin(emptyArrayUInt8())/' "${file}"
    echo "replaced: $(grep -c 'arrayJoin(emptyArrayUInt8())' "${file}")"
done

${CLICKHOUSE_LOCAL} --path "${WORKING_DIR}" --multiquery -q "
    SELECT 'other columns', x FROM t;
    SELECT * FROM t; -- { serverError CORRUPTED_DATA }
    SELECT x FROM t WHERE y = 0; -- { serverError CORRUPTED_DATA }
    -- The conversion of a Nullable column to a column that is not Nullable looks at the recorded value.
    ALTER TABLE t MODIFY COLUMN y UInt8 DEFAULT 7 SETTINGS alter_sync = 0, mutations_sync = 0;
    SELECT * FROM t; -- { serverError CORRUPTED_DATA }
" </dev/null

rm -rf "${WORKING_DIR}"
