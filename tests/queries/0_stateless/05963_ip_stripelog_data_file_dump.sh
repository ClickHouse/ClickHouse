#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `IPv4` is a 32-bit number and is stored as little endian on all platforms, `IPv6` is a byte array in network order.
# This test dumps the decompressed data file of a `StripeLog` table, so a host order layout on a big endian host is
# visible as a byte difference. On little endian hosts the bytes are the same either way, so the test guards big endian
# hosts only. Every `IPv4` column has an `IPv6` column of the same shape. The `IPv6` bytes must be identical on all
# hosts, they show that the `IPv4` conversion does not leak into `IPv6`.

# `data.bin` of `StripeLog` is written with the server default codec, so its compressed bytes depend on the version of
# the compression library. It is dumped decompressed.

$CLICKHOUSE_CLIENT --query="DROP TABLE IF EXISTS tbl"
$CLICKHOUSE_CLIENT --query="
    CREATE TABLE tbl
    (
        ip4 IPv4, ip6 IPv6,
        n4 Nullable(IPv4), n6 Nullable(IPv6),
        a4 Array(IPv4), a6 Array(IPv6)
    ) ENGINE = StripeLog"

# `1.2.3.4` is `04 03 02 01` as little endian, `2001:db8::102:304` is `20 01 0d b8 .. 01 02 03 04` in network order.
$CLICKHOUSE_CLIENT --query="
    INSERT INTO tbl VALUES
    (
        '1.2.3.4', '2001:db8::102:304',
        '1.2.3.4', '2001:db8::102:304',
        ['1.2.3.4', '255.0.0.1'], ['2001:db8::102:304', 'ffff::1']
    ),
    (
        '255.0.0.1', 'ffff::1',
        NULL, NULL,
        [], []
    )"

# Makes the next query read the table from its files: while the table is attached, the index of `StripeLog`
# is served from memory.
$CLICKHOUSE_CLIENT --query="DETACH TABLE tbl"
$CLICKHOUSE_CLIENT --query="ATTACH TABLE tbl"

echo "select"
$CLICKHOUSE_CLIENT --query="SELECT ip4, ip6, n4, n6, a4, a6 FROM tbl ORDER BY ip4"

echo "data.bin decompressed"
data_dir=$($CLICKHOUSE_CLIENT --query="SELECT data_paths[1] FROM system.tables WHERE name = 'tbl' AND database = currentDatabase()")
${CLICKHOUSE_COMPRESSOR} --decompress < "${data_dir}data.bin" | hexdump -C

$CLICKHOUSE_CLIENT --query="DROP TABLE tbl"
