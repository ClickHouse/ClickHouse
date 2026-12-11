#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Files that are not valid captures are errors: a file that is not a capture at all, a file that
# ends in the middle of a header, of a record or of a block, a version that is not known, and
# lengths that contradict each other or the size of the file.

DATA_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_pcap"
trap 'rm -rf "$DATA_DIR"' EXIT
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"
python3 "$CUR_DIR/data_pcap/generate.py" "$DATA_DIR"

find "$DATA_DIR/malformed" -type f | sed 's|.*/||' | LC_ALL=C sort | while read -r f; do
    echo "$f: $($CLICKHOUSE_LOCAL -q "SELECT count() FROM file('$DATA_DIR/malformed/$f', PCAP) FORMAT TSV" 2>&1 \
        | grep -o -m1 -E 'CANNOT_READ_ALL_DATA|INCORRECT_DATA|UNKNOWN_FORMAT_VERSION')"
done

# The packets before the damaged place are not returned either: the query fails.
echo "--- no rows from a file that ends inside a packet ---"
$CLICKHOUSE_LOCAL -q "SELECT number FROM file('$DATA_DIR/malformed/cut_packet.pcap', PCAP) FORMAT TSV" 2>/dev/null | wc -l

# An empty file is not a capture, while a capture without packets is an empty table. The
# structure is given, because the structure of an empty file is not inferred for any format.
echo "--- an empty file and a capture without packets ---"
: > "$DATA_DIR/empty.pcap"
$CLICKHOUSE_LOCAL -q "SELECT count() FROM file('$DATA_DIR/empty.pcap', PCAP, 'number UInt64') FORMAT TSV" 2>&1 | grep -o -m1 'CANNOT_READ_ALL_DATA'
head -c 24 "$DATA_DIR/packets.pcap" > "$DATA_DIR/no_packets.pcap"
$CLICKHOUSE_LOCAL -q "SELECT count() FROM file('$DATA_DIR/no_packets.pcap', PCAP) FORMAT TSV"

