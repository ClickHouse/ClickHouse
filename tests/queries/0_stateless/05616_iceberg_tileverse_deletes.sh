#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg is not in fast test

# Merge-on-read deletes in Iceberg tables written by Apache Iceberg (Spark 3.4.1 + Iceberg 1.7.1, Iceberg 1.11.0 Java API).
# The tables come from the parquetry test kit, see `data_iceberg/tileverse/README.md`.
# The metadata is rooted at `file:///iceberg-<corpus>/<table>`, which is resolved relative to the table directory;
# the queries run with `data_iceberg/tileverse` as the current directory.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A scratch copy of a table is made in the directory the test starts in.
WORK_DIR="$PWD/${CLICKHOUSE_TEST_UNIQUE_NAME}_positional"

cd "$CUR_DIR/data_iceberg/tileverse" || exit 1

$CLICKHOUSE_LOCAL -q "
-- Format version 2, one data file with id 0..999 (value = id * 1.5) and one positional delete file
-- with 110 positions (300..399 and 595..604). When the table was vendored, the paths were rewritten,
-- but not the \`lower_bounds\`/\`upper_bounds\` of \`file_path\` (field id 2147483546) of the delete file,
-- which still name the data file at its original path. By these bounds the delete file does not
-- reference the data file, so Apache Iceberg (\`DeleteFileIndex\`) and PyIceberg do not apply it and
-- read 1000 rows; parquetry ignores the bounds and expects 890. The table is read again below from a copy
-- with corrected bounds, where the delete file is applied.
SELECT 'positional';
SELECT count(), sum(id), countIf(id BETWEEN 300 AND 399), countIf(id BETWEEN 595 AND 604), countIf(value != id * 1.5) FROM icebergLocal('iceberg-deletes/positional');

-- Format version 2, an equality delete keyed on (category, flag) with the tuples ('a', 'x') and (NULL, 'y'):
-- only ids 1 and 2 match, NULL matches NULL.
SELECT 'equality';
SELECT * FROM icebergLocal('iceberg-deletes/equality') ORDER BY id;
SELECT count() FROM icebergLocal('iceberg-deletes/equality');

-- Partitioned by identity(category); \`category\` is dropped from the data files and comes from the partition
-- value. An equality delete keyed on \`category\` = 'a' removes ids 0..4.
SELECT 'equality-evolved';
SELECT * FROM icebergLocal('iceberg-deletes/equality-evolved') ORDER BY id;
SELECT count() FROM icebergLocal('iceberg-deletes/equality-evolved') WHERE category = 'a';
"

# Format version 3, one data file with id 0..99 and a deletion vector removing positions 10..14, 50, 73, 97..99.
# When the table was vendored, the paths were rewritten in the metadata, but not in the footer of the Puffin file:
# the `referenced-data-file` of the vector still names the data file at its original path, so the Puffin file assigns
# the vector to another file than the manifest does. Such a table is refused. Apache Iceberg (`BaseDeleteLoader`)
# reads the vector at the offset of the manifest entry without the footer and deletes the 10 positions, as parquetry
# expects; PyIceberg takes the data file of a vector from the footer and does not apply it. The table is read again
# below from a copy with the footer corrected, where the vector is applied.
echo 'deletion-vectors'
error=$($CLICKHOUSE_LOCAL -q "SELECT count() FROM icebergLocal('iceberg-deletes/deletion-vectors')" 2>&1)
echo "$error" | grep -o -m1 'ICEBERG_SPECIFICATION_VIOLATION'
# The message names the path in the footer.
echo "$error" | grep -c "referenced-data-file. is '/Users/[^']*/dv-gen/work/warehouse/events/data/data-events.parquet'"

# The same table with the bounds corrected, in a scratch copy: both bounds of `file_path` in the delete manifest are
# rewritten to name the vendored data file, as the paths of the data and delete files were. Then the delete file
# is applied and the 110 positions are deleted, as parquetry expects.
rm -rf "$WORK_DIR"
mkdir -p "$WORK_DIR/iceberg-deletes"
cp -r iceberg-deletes/positional "$WORK_DIR/iceberg-deletes/"
python3 - "$WORK_DIR"/iceberg-deletes/positional/metadata/46d6a0a9-8b4e-45b4-82b4-aa4a756aa15d-m0.avro <<'EOF'
import re
import sys
import zlib

OLD_ROOT = b'/Users/groldan/git/tileverse-io/parquetry-iceberg/internal/parquetry-testkit/fixtures-gen/iceberg-deletes/work/warehouse/db/events'
NEW_ROOT = b'file:///iceberg-deletes/positional'


def read_long(data, pos):
    shift = result = 0
    while True:
        byte = data[pos]
        pos += 1
        result |= (byte & 0x7f) << shift
        shift += 7
        if not byte & 0x80:
            return (result >> 1) ^ -(result & 1), pos


def write_long(value):
    value = (value << 1) ^ (value >> 63)
    out = b''
    while value > 0x7f:
        out += bytes([(value & 0x7f) | 0x80])
        value >>= 7
    return out + bytes([value])


def correct_bound(match):
    # A bound is an Avro `bytes` value: its length and the path.
    old_path = match.group(2)
    assert match.group(1) == write_long(len(old_path))
    new_path = NEW_ROOT + old_path[len(OLD_ROOT):]
    return write_long(len(new_path)) + new_path


path = sys.argv[1]
data = open(path, 'rb').read()
# The manifest is an Avro file with one deflate block: the header ends with the sync marker, which also ends the file.
sync_marker = data[-16:]
count_pos = data.index(sync_marker) + 16
_, size_pos = read_long(data, count_pos)
size, block_pos = read_long(data, size_pos)
assert block_pos + size + 16 == len(data)
block = zlib.decompress(data[block_pos:block_pos + size], -15)
block, replaced = re.subn(rb'(..)(' + re.escape(OLD_ROOT) + rb'[\x20-\x7e]*?\.parquet)', correct_bound, block, flags=re.DOTALL)
assert replaced == 2
compressor = zlib.compressobj(-1, zlib.DEFLATED, -15)
block = compressor.compress(block) + compressor.flush()
open(path, 'wb').write(data[:size_pos] + write_long(len(block)) + block + sync_marker)
EOF

# The table with the deletion vector, with the footer of the Puffin file corrected in a scratch copy: its
# `referenced-data-file` is rewritten to name the vendored data file, as the paths in the metadata were. Then the vector
# is applied and the 10 positions are deleted, as parquetry expects.
cp -r iceberg-deletes/deletion-vectors "$WORK_DIR/iceberg-deletes/"
python3 - "$WORK_DIR"/iceberg-deletes/deletion-vectors/data/00001-1-82c60326-842a-45f9-9b6b-7ebb1f26c0ac-00001.puffin <<'EOF'
import json
import struct
import sys

OLD_ROOT = '/Users/groldan/git/tileverse-io/parquetry-iceberg/internal/parquetry-testkit/fixtures-gen/iceberg-deletes/dv-gen/work/warehouse/events'
NEW_ROOT = 'file:///iceberg-deletes/deletion-vectors'

path = sys.argv[1]
data = open(path, 'rb').read()
# A Puffin file ends with the footer payload (JSON), its length, the flags and the magic.
payload_pos = len(data) - 12 - struct.unpack('<i', data[-12:-8])[0]
footer = json.loads(data[payload_pos:-12])
(blob,) = footer['blobs']
old_path = blob['properties']['referenced-data-file']
assert old_path.startswith(OLD_ROOT + '/')
blob['properties']['referenced-data-file'] = NEW_ROOT + old_path[len(OLD_ROOT):]
payload = json.dumps(footer).encode()
open(path, 'wb').write(data[:payload_pos] + payload + struct.pack('<i', len(payload)) + data[-8:])
EOF

cd "$WORK_DIR" || exit 1

$CLICKHOUSE_LOCAL -q "
SELECT 'positional, corrected bounds';
SELECT count(), sum(id), countIf(id BETWEEN 300 AND 399), countIf(id BETWEEN 595 AND 604), countIf(value != id * 1.5) FROM icebergLocal('iceberg-deletes/positional');
SELECT id, _row_number FROM icebergLocal('iceberg-deletes/positional') WHERE id BETWEEN 298 AND 401 OR id BETWEEN 593 AND 606 ORDER BY id;

SELECT 'deletion-vectors, corrected footer';
SELECT count(), sum(id), countIf(value != id * 1.5), countIf(category != ['a', 'b', 'c'][id % 3 + 1]) FROM icebergLocal('iceberg-deletes/deletion-vectors');
SELECT arrayFilter(x -> x NOT IN (SELECT id FROM icebergLocal('iceberg-deletes/deletion-vectors')), range(100));
SELECT id, _row_number FROM icebergLocal('iceberg-deletes/deletion-vectors') WHERE id BETWEEN 9 AND 15 ORDER BY id;
"

cd "$CUR_DIR" || exit 1
rm -rf "$WORK_DIR"
