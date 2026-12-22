#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The variants of the two capture file formats. Classic pcap: both byte orders, timestamps in
# microseconds and in nanoseconds, the record header of the modified format, and the order of the
# two lengths in the version 2.2. pcapng: several interfaces with their own link types, units of
# the timestamps and offsets, the three kinds of packet blocks, the blocks that are skipped, and
# a second section in the other byte order.

DATA_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_pcap"
trap 'rm -rf "$DATA_DIR"' EXIT
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"
python3 "$CUR_DIR/data_pcap/generate.py" "$DATA_DIR"

for f in nanosecond.pcap big_endian.pcap big_endian_nanosecond.pcap modified.pcap version_2_2.pcap interfaces.pcapng; do
    $CLICKHOUSE_LOCAL -q "
    SELECT '$f', number, toUnixTimestamp64Nano(timestamp), capture_length, original_length, link_type, protocols, src_port, dst_port, length(raw)
    FROM file('$DATA_DIR/$f', PCAP)
    ORDER BY number FORMAT TSV"
done

echo "--- the bytes of the packets do not depend on the container ---"
$CLICKHOUSE_LOCAL -q "
WITH
    (SELECT raw FROM file('$DATA_DIR/packets.pcap', PCAP) WHERE number = 1) AS first,
    (SELECT substring(raw, 1, 34) FROM file('$DATA_DIR/packets.pcap', PCAP) WHERE number = 2) AS second
SELECT
    (SELECT groupArray(raw) FROM (SELECT raw FROM file('$DATA_DIR/{nanosecond,big_endian,big_endian_nanosecond,modified,version_2_2}.pcap', PCAP) ORDER BY _file, number))
        = arrayFlatten(arrayWithConstant(5, [first, second]))
FORMAT TSV"

echo "--- a capture of several interfaces by the link type ---"
$CLICKHOUSE_LOCAL -q "
SELECT link_type, count(), min(number), max(number)
FROM file('$DATA_DIR/interfaces.pcapng', PCAP)
GROUP BY link_type
ORDER BY link_type FORMAT TSV"

# Only the container is parsed when no column needs the packet to be dissected.
echo "--- the columns of the container only ---"
$CLICKHOUSE_LOCAL -q "
SELECT count(), sum(capture_length), sum(original_length), min(toUnixTimestamp64Nano(timestamp)), max(toUnixTimestamp64Nano(timestamp))
FROM file('$DATA_DIR/interfaces.pcapng', PCAP) FORMAT TSV"

# The same rows as above when the file arrives in pieces smaller than a header, a block or a
# packet.
echo "--- in small pieces ---"
for f in big_endian_nanosecond.pcap interfaces.pcapng; do
    $CLICKHOUSE_LOCAL --storage_file_read_method pread --max_read_buffer_size 5 -q "
    SELECT '$f', number, toUnixTimestamp64Nano(timestamp), capture_length, original_length, link_type, protocols, src_port, dst_port, length(raw)
    FROM file('$DATA_DIR/$f', PCAP)
    ORDER BY number FORMAT TSV"
done

