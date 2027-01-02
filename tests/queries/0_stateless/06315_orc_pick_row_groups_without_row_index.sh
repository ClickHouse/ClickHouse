#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the ORC format is not built in fasttest.

# Row group pruning when the row indexes do not describe every row group of a stripe
# (`RowReader::pickRowGroups`, src/Processors/Formats/Impl/ORC/Reader.cpp).
#
# The ORC specification (https://orc.apache.org/specification/ORCv1/, sections "Row Group Index"
# and "File Footer") makes the per column row index an optional stream and `rowIndexStride` a
# declaration of the writer, so a reader can find no index for a predicate column, or indexes with
# fewer entries than that stride implies. Pruning must then fall back to reading the row groups it
# cannot judge: a row index is an optimisation and never changes the answer of a query.
#
# A predicate that lets the pruning skip a row group of a file whose selected column has no row
# index throws std::out_of_range instead of returning the rows: that is
# https://github.com/ClickHouse/ClickHouse/issues/136806. The cases below avoid it, so every
# result asserted here is the result the unedited file gives.
#
# Each case below asks the same question twice, of the file as written and of a copy whose
# metadata was edited, and the two answers must agree.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK}"
mkdir -p "${WORK}"

# One stripe of 30 row groups. `none` keeps the stripe footer and the file footer as plain
# protobuf, so the two fields below can be edited without re-encoding the file.
$CLICKHOUSE_LOCAL -q "
INSERT INTO FUNCTION file('${WORK}/written.orc', ORC)
SELECT toInt64(number) AS x, toInt64(number % 7) AS y FROM numbers(30000)
SETTINGS max_block_size = 30000, output_format_orc_row_index_stride = 1000,
    output_format_orc_compression_method = 'none', engine_file_truncate_on_insert = 1"

python3 - "${WORK}" <<'EOF'
import sys

work = sys.argv[1]
data = open(work + '/written.orc', 'rb').read()

# A `Stream` of the stripe footer: field 1 `kind` (6 = ROW_INDEX, 7 = BLOOM_FILTER), field 2
# `column` (2 = `y`). Giving the row index of `y` a kind the reader does not use leaves `y`
# without a row index; the length of the stream is field 3 and stays, so no offset moves.
row_index_of_y = b'\x08\x06\x10\x02'
# Field 8 `rowIndexStride` of the file footer. 1000 and 500 are both two byte varints, so the
# halved stride doubles the number of row groups the footer claims while the file keeps its
# 30 index entries per column.
stride_1000, stride_500 = b'\x40\xe8\x07', b'\x40\xf4\x03'

print('row index streams of column y:', data.count(row_index_of_y))
print('declarations of rowIndexStride = 1000:', data.count(stride_1000))
open(work + '/no_index.orc', 'wb').write(data.replace(row_index_of_y, b'\x08\x07\x10\x02'))
open(work + '/half_stride.orc', 'wb').write(data.replace(stride_1000, stride_500))
EOF

# `no_index.orc` has no row index for `y`, `half_stride.orc` claims 60 row groups and describes 30.
# The control reads every file whole, with the pruning switched off.
$CLICKHOUSE_LOCAL -q "
SELECT 'control written', count(), sum(x), sum(y) FROM file('${WORK}/written.orc', 'ORC')
    SETTINGS input_format_orc_filter_push_down = 0;
SELECT 'control no_index', count(), sum(x), sum(y) FROM file('${WORK}/no_index.orc', 'ORC')
    SETTINGS input_format_orc_filter_push_down = 0;
SELECT 'control half_stride', count(), sum(x), sum(y) FROM file('${WORK}/half_stride.orc', 'ORC')
    SETTINGS input_format_orc_filter_push_down = 0;

-- The only predicate column has no row index: nothing can be pruned, every row group is read.
SELECT 'only predicate column written', count() FROM file('${WORK}/written.orc', 'ORC')
    WHERE y > 5 SETTINGS input_format_orc_filter_push_down = 1;
SELECT 'only predicate column no_index', count() FROM file('${WORK}/no_index.orc', 'ORC')
    WHERE y > 5 SETTINGS input_format_orc_filter_push_down = 1;

-- One of two predicate columns has no row index, the other one has: the row groups are judged by
-- the index of x alone, and the predicate on y still decides which rows are returned.
SELECT 'one predicate column written', count(), sum(y) FROM file('${WORK}/written.orc', 'ORC')
    WHERE y = 3 AND toDateTime(x) >= toDateTime(0) SETTINGS input_format_orc_filter_push_down = 1;
SELECT 'one predicate column no_index', count(), sum(y) FROM file('${WORK}/no_index.orc', 'ORC')
    WHERE y = 3 AND toDateTime(x) >= toDateTime(0) SETTINGS input_format_orc_filter_push_down = 1;

-- Every row index is shorter than the number of row groups the footer claims: no index can be
-- used and the whole stripe is read.
SELECT 'short indexes written', count(), max(y) FROM file('${WORK}/written.orc', 'ORC')
    WHERE toDateTime(x) > toDateTime(29000) SETTINGS input_format_orc_filter_push_down = 1;
SELECT 'short indexes half_stride', count(), max(y) FROM file('${WORK}/half_stride.orc', 'ORC')
    WHERE toDateTime(x) > toDateTime(29000) SETTINGS input_format_orc_filter_push_down = 1;"

rm -rf "${WORK}"
