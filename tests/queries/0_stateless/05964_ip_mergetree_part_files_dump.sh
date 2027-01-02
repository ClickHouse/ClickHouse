#!/usr/bin/env bash
# Tags: no-darwin, no-shared-merge-tree
# - no-darwin - the macOS filesystem (APFS) is case-insensitive, so `MergeTree` hashes the file names of the streams of
#   a `Wide` part, and `ip4.bin` and `ip6.bin` do not exist there.
# - no-shared-merge-tree - the test dumps the files of `MergeTree` parts, `SharedMergeTree` lays out the granules of a
#   `Compact` part differently.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `IPv4` is a 32-bit number and is stored as little endian on all platforms, `IPv6` is a byte array in network order.
# This test dumps the files of the parts: the data files of the columns of a `Wide` part, the data file of a `Compact`
# part and the primary index, so a host order layout on a big endian host is visible as a byte difference. On little
# endian hosts the bytes are the same either way, so the test guards big endian hosts only. Every `IPv4` column has an
# `IPv6` column of the same shape. The `IPv6` bytes must be identical on all hosts, they show that the `IPv4`
# conversion does not leak into `IPv6`.
#
# The columns use `CODEC(NONE)` and the primary index is not compressed, so the dumps do not depend on a compression
# library. The data files are still written in blocks with a header and a checksum, so they are dumped decompressed.

dump_file()
{
    echo "$2:"
    hexdump -C "$1$2"
}

dump_compressed_file()
{
    echo "$2 decompressed:"
    ${CLICKHOUSE_COMPRESSOR} --decompress < "$1$2" | hexdump -C
}

# The tables are in a directory of `clickhouse-local`, so the part files are on the local disk whatever the storage
# policy of the test server is, and a second `clickhouse-local` reads the part from the disk.
DATA_DIR=$CLICKHOUSE_TMP/ip_part_files_$CLICKHOUSE_DATABASE

# `1.2.3.4` is `04 03 02 01` as little endian, `2001:db8::102:304` is `20 01 0d b8 .. 01 02 03 04` in network order.
for part_type in Wide Compact
do
    if [ "$part_type" == "Wide" ]; then
        min_bytes_for_wide_part=0
    else
        min_bytes_for_wide_part=1000000000
    fi

    echo "$part_type"
    rm -rf "$DATA_DIR"
    mkdir -p "$DATA_DIR"

    # `Compact` parts need the adaptive index granularity. `compact_parts_max_granules_to_buffer = 1` writes every
    # granule as a separate stripe, so the columns of a row are adjacent in the data file of a `Compact` part.
    $CLICKHOUSE_LOCAL --path "$DATA_DIR" -q "
        CREATE TABLE tbl (ip4 IPv4 CODEC(NONE), ip6 IPv6 CODEC(NONE)) ENGINE = MergeTree ORDER BY (ip4, ip6)
        SETTINGS min_bytes_for_wide_part = $min_bytes_for_wide_part, min_rows_for_wide_part = $min_bytes_for_wide_part,
            index_granularity = 1, index_granularity_bytes = 10485760, compress_primary_key = 0,
            ratio_of_defaults_for_sparse_serialization = 1, compact_parts_max_granules_to_buffer = 1;
        INSERT INTO tbl VALUES
            ('1.2.3.4', '2001:db8::102:304'),
            ('255.0.0.1', 'ffff::1'),
            ('4.3.2.1', '2001:db8::403:201')"

    part_path=$($CLICKHOUSE_LOCAL --path "$DATA_DIR" -q "SELECT path FROM system.parts WHERE database = currentDatabase() AND table = 'tbl' AND active")
    echo "part type: $($CLICKHOUSE_LOCAL --path "$DATA_DIR" -q "SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 'tbl' AND active")"

    dump_file "$part_path" primary.idx
    if [ "$part_type" == "Wide" ]; then
        dump_compressed_file "$part_path" ip4.bin
        dump_compressed_file "$part_path" ip6.bin
    else
        dump_compressed_file "$part_path" data.bin
    fi

    # Read the part from the disk, the bytes above are the bytes that are read.
    $CLICKHOUSE_LOCAL --path "$DATA_DIR" -q "SELECT ip4, toUInt32(ip4), ip6, hex(ip6) FROM tbl ORDER BY ip4"
    $CLICKHOUSE_LOCAL --path "$DATA_DIR" -q "SELECT count() FROM tbl WHERE ip4 = toIPv4('1.2.3.4') AND ip6 = toIPv6('2001:db8::102:304')"
done

rm -rf "$DATA_DIR"
