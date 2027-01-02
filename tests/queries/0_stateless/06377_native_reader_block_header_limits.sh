#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# NativeReader::read (src/Formats/NativeReader.cpp) decodes one block of the `Native` layout: the number of
# columns and of rows, then the name, the type and the data of each column. The cases below are the ones where
# it must refuse the block or fill it from the header instead of from the data.
#  * The block header is read before any column, so the number of columns it declares is checked against
#    DEFAULT_NATIVE_BINARY_MAX_NUM_COLUMNS (src/Core/Defines.h, 1000000): a count above it belongs to no writer
#    and the block is rejected rather than used to drive a loop over that many columns.
#  * `input_format_null_as_default` is documented in src/Core/FormatFactorySettings.h: "If column type is not
#    nullable and this setting is disabled, then inserting NULL causes an exception", and with the setting
#    enabled "NULL fields are initialized with default column values". A `NativeWithDefaults` block whose column
#    is Nullable(UInt32) while the header asks for UInt32 is exactly that input, and both answers keep the four
#    rows that the block header declares: the rows marked by the defaults mask and the NULL row take the
#    default of the target type, the other rows keep their value.
#  * A `StripeLog` table is the one reader that drives NativeReader by an index instead of by the stream: the
#    index names the blocks and the columns that the data file holds. When the data ends before the index is
#    exhausted the read fails with CANNOT_READ_ALL_DATA; it must not report the rows it could still decode.

errcode() { grep -oE '\([A-Z_]+\)$' | tr -d '()' | head -1; }

# 1000001 columns and 0 rows, as two VarUInts.
echo '-- a block header that declares more columns than Native accepts'
$CLICKHOUSE_CLIENT -q "SELECT * FROM format(Native, 'x UInt32', x'c1843d00')" 2>&1 | errcode

# One column 'x' of type Nullable(UInt32) and four rows: the defaults mask marks the first row, and of the three
# remaining values the second one is NULL. The header below asks for a non-nullable UInt32.
block="01040178104e756c6c61626c652855496e743332290101000000000100070000000000000009000000"

echo '-- a NULL where the header has no Nullable type, input_format_null_as_default = 0'
$CLICKHOUSE_CLIENT -q "
SELECT count(), groupArray(x) FROM format(NativeWithDefaults, 'x UInt32', x'$block')
SETTINGS input_format_null_as_default = 0" 2>&1 | errcode

echo '-- the same block, input_format_null_as_default = 1'
$CLICKHOUSE_CLIENT -q "
SELECT count(), groupArray(x) FROM format(NativeWithDefaults, 'x UInt32', x'$block')
SETTINGS input_format_null_as_default = 1"

data="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.data"
rm -rf "${data:?}"

echo '-- a StripeLog whose data file holds every block of its index'
$CLICKHOUSE_LOCAL --path "$data" -m -q "
CREATE TABLE sl (x UInt32) ENGINE = StripeLog;
INSERT INTO sl SELECT number FROM numbers(3);
SELECT count() FROM sl;"

# The index keeps the blocks it was written with, so emptying the data file leaves it describing data that is
# no longer there. The size is taken before the read, so this is a short stream and not a missing file.
part=$($CLICKHOUSE_LOCAL --path "$data" -q "
SELECT data_paths[1] FROM system.tables WHERE database = currentDatabase() AND name = 'sl'")
truncate -s 0 "$part/data.bin"

echo '-- the data file is empty while the index still names its blocks'
$CLICKHOUSE_LOCAL --path "$data" -q "SELECT count() FROM sl" 2>&1 | errcode

rm -rf "${data:?}"
