#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `IPv4` is a 32-bit number and is stored as little endian on all platforms, `IPv6` is a byte array in network order.
# This test dumps the bytes of the `Native` and `RowBinary` formats, so a host order layout on a big endian host is
# visible as a byte difference. On little endian hosts the bytes are the same either way, so the test guards big endian
# hosts only. Every `IPv4` case is followed by the same `IPv6` case. The `IPv6` bytes must be identical on all hosts,
# they show that the `IPv4` conversion does not leak into `IPv6`.

# `1.2.3.4` is `04 03 02 01` as little endian, `2001:db8::102:304` is `20 01 0d b8 .. 01 02 03 04` in network order.
IP4_VALUES="'1.2.3.4', '255.0.0.1', '0.0.0.0'"
IP6_VALUES="'2001:db8::102:304', 'ffff::1', '::'"

dump()
{
    echo "-- $1"
    $CLICKHOUSE_LOCAL -q "$1 FORMAT Native" | hexdump -C
}

dump_rowbinary()
{
    echo "-- $1"
    $CLICKHOUSE_LOCAL -q "$1 FORMAT RowBinary" | hexdump -C
}

echo "plain"
dump "SELECT toIPv4(arrayJoin([$IP4_VALUES])) AS ip"
dump "SELECT toIPv6(arrayJoin([$IP6_VALUES])) AS ip"
echo "IPv4 has the bytes of the UInt32 with the same value"
dump "SELECT arrayJoin([toUInt32(16909060), toUInt32(4278190081), toUInt32(0)]) AS ip"

echo "Nullable"
dump "SELECT CAST(arrayJoin([$IP4_VALUES, NULL]) AS Nullable(IPv4)) AS ip"
dump "SELECT CAST(arrayJoin([$IP6_VALUES, NULL]) AS Nullable(IPv6)) AS ip"

echo "Array"
dump "SELECT arrayJoin([[toIPv4('1.2.3.4'), toIPv4('255.0.0.1')], [], [toIPv4('0.0.0.0')]]) AS ip"
dump "SELECT arrayJoin([[toIPv6('2001:db8::102:304'), toIPv6('ffff::1')], [], [toIPv6('::')]]) AS ip"

echo "Tuple"
dump "SELECT (toIPv4('1.2.3.4'), toUInt8(1)) AS ip"
dump "SELECT (toIPv6('2001:db8::102:304'), toUInt8(1)) AS ip"

echo "Map"
dump "SELECT map(toIPv4('1.2.3.4'), toUInt8(1), toIPv4('255.0.0.1'), toUInt8(2)) AS ip"
dump "SELECT map(toIPv6('2001:db8::102:304'), toUInt8(1), toIPv6('ffff::1'), toUInt8(2)) AS ip"

echo "LowCardinality"
dump "SELECT toLowCardinality(toIPv4(arrayJoin([$IP4_VALUES]))) AS ip"
dump "SELECT toLowCardinality(toIPv6(arrayJoin([$IP6_VALUES]))) AS ip"

echo "Dynamic with a typed variant"
dump "SELECT toIPv4(arrayJoin([$IP4_VALUES]))::Dynamic AS ip"
dump "SELECT toIPv6(arrayJoin([$IP6_VALUES]))::Dynamic AS ip"

echo "RowBinary"
dump_rowbinary "SELECT toIPv4(arrayJoin([$IP4_VALUES])) AS ip"
dump_rowbinary "SELECT toIPv6(arrayJoin([$IP6_VALUES])) AS ip"

# A larger block, so print only a checksum of the bytes.
echo "large block, checksum of the bytes"
$CLICKHOUSE_LOCAL -q "SELECT toIPv4(16909060 + number * 257) AS ip FROM numbers(5000) FORMAT Native" | md5sum
$CLICKHOUSE_LOCAL -q "SELECT toIPv6(concat('2001:db8::', hex(number), ':304')) AS ip FROM numbers(5000) FORMAT Native" | md5sum

# Read bytes that are written by hand, independent of the writer above: two columns `ip4` and `ip6` with three rows.
# Block: 2 columns, 3 rows, then for each column the name, the type name and the data.
echo "read"
IP4_BYTES="04030201""010000ff""00000000"
IP6_BYTES="20010db8000000000000000001020304""ffff0000000000000000000000000001""00000000000000000000000000000000"
BLOCK="0203""03697034""0449507634""$IP4_BYTES""03697036""0449507636""$IP6_BYTES"
$CLICKHOUSE_LOCAL -q "SELECT unhex('$BLOCK') FORMAT RawBLOB" \
    | $CLICKHOUSE_LOCAL --input-format Native --structure 'ip4 IPv4, ip6 IPv6' \
        -q "SELECT ip4, toUInt32(ip4), ip6, hex(ip6) FROM table"
