#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `IPv4` is a 32-bit number and is stored as little endian on all platforms, `IPv6` is a byte array in network order.
# Values that do not fit into the typed columns of `Dynamic` are stored in the shared variant, as
# `<encoded data type><value written by the serialization of the type>`. This test dumps the `Native` format of
# `Dynamic(max_types = 0)`, where every value is in the shared variant, and of a `MergeTree` table with such columns,
# so a host order layout on a big endian host is visible as a byte difference. On little endian hosts the bytes are
# the same either way, so the test guards big endian hosts only. Every `IPv4` case is followed by the same `IPv6`
# case. The `IPv6` bytes must be identical on all hosts, they show that the `IPv4` conversion does not leak into `IPv6`.
#
# A value gets into the shared variant in two ways: from a `Field` (`INSERT ... VALUES`) and from a column (`CAST`,
# `INSERT ... SELECT`). Both must write the same bytes, which is checked here by comparing them.
#
# The conversion of a value of the types `IPv4` or `IPv6` to `JSON` goes through strings, so no `IPv4` can get to the
# shared data of a `JSON` column and there is no case for it. `JSON` with typed paths is dumped instead.

# The size of the blocks and the format of `Dynamic` in `Native` are pinned, so the bytes do not depend on the settings
# that the test runner randomizes. The reading in order is disabled, because it reads in the reverse order when the
# primary key is reversed (`force_primary_key_reverse_order`), and then it gives a block per granule, not a single
# block. A vertical merge in `OPTIMIZE ... FINAL` writes a granule per merged part, so the merged part has several
# granules.
SETTINGS="SETTINGS max_block_size = 65409, max_threads = 1, optimize_read_in_order = 0, output_format_native_use_flattened_dynamic_and_json_serialization = 0"

dump()
{
    echo "-- $1"
    $CLICKHOUSE_CLIENT -q "$1 $SETTINGS FORMAT Native" | hexdump -C
}

# Prints "equal" if the `Native` format of the two queries is the same.
compare()
{
    if [ "$($CLICKHOUSE_CLIENT -q "$1 $SETTINGS FORMAT Native" | md5sum)" == "$($CLICKHOUSE_CLIENT -q "$2 $SETTINGS FORMAT Native" | md5sum)" ]; then
        echo "equal"
    else
        echo "different"
    fi
}

reattach()
{
    $CLICKHOUSE_CLIENT -q "DETACH TABLE $1"
    $CLICKHOUSE_CLIENT -q "ATTACH TABLE $1"
}

IP4="toIPv4('1.2.3.4')"
IP6="toIPv6('2001:db8::102:304')"

echo "from a column (CAST)"
for ip in "$IP4" "$IP6"
do
    dump "SELECT $ip::Dynamic(max_types = 0) AS d"
    dump "SELECT [$ip, $ip]::Dynamic(max_types = 0) AS d"
    dump "SELECT ($ip, toUInt8(1))::Dynamic(max_types = 0) AS d"
done

# Only a scalar can be inserted as a `Field` of the type `IPv4`, an array or a tuple in `VALUES` is parsed as a string.
echo "from a Field (INSERT ... VALUES)"
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS from_field"
$CLICKHOUSE_CLIENT -q "CREATE TABLE from_field (v4 Dynamic(max_types = 0), v6 Dynamic(max_types = 0)) ENGINE = Memory"
$CLICKHOUSE_CLIENT -q "INSERT INTO from_field VALUES ($IP4, $IP6)"
dump "SELECT v4 FROM from_field"
dump "SELECT v6 FROM from_field"

echo "the two ways write the same bytes"
compare "SELECT $IP4::Dynamic(max_types = 0) AS v4" "SELECT v4 FROM from_field"
compare "SELECT $IP6::Dynamic(max_types = 0) AS v6" "SELECT v6 FROM from_field"
$CLICKHOUSE_CLIENT -q "DROP TABLE from_field"

echo "MergeTree, a Field"
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS tbl_field"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE tbl_field (i UInt8, v4 Dynamic(max_types = 0), v6 Dynamic(max_types = 0)) ENGINE = MergeTree ORDER BY i
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1"
$CLICKHOUSE_CLIENT -q "INSERT INTO tbl_field VALUES (1, $IP4, $IP6)"
reattach tbl_field
dump "SELECT v4 FROM tbl_field"
dump "SELECT v6 FROM tbl_field"

echo "MergeTree, a column"
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS tbl_column"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE tbl_column
    (
        i UInt8,
        v4 Dynamic(max_types = 0), v6 Dynamic(max_types = 0),
        a4 Dynamic(max_types = 0), a6 Dynamic(max_types = 0),
        t4 Dynamic(max_types = 0), t6 Dynamic(max_types = 0),
        j JSON(a IPv4, b IPv6)
    ) ENGINE = MergeTree ORDER BY i
    SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, ratio_of_defaults_for_sparse_serialization = 1"
$CLICKHOUSE_CLIENT -q "INSERT INTO tbl_column SELECT 1, $IP4, $IP6, [$IP4, $IP4], [$IP6, $IP6], ($IP4, 1), ($IP6, 1), '{\"a\" : \"1.2.3.4\", \"b\" : \"2001:db8::102:304\"}'"
reattach tbl_column
for c in v4 v6 a4 a6 t4 t6 j
do
    dump "SELECT $c FROM tbl_column"
done

echo "a Field and a column write the same bytes"
compare "SELECT v4 FROM tbl_field" "SELECT v4 FROM tbl_column"
compare "SELECT v6 FROM tbl_field" "SELECT v6 FROM tbl_column"

echo "merged part"
$CLICKHOUSE_CLIENT -q "INSERT INTO tbl_column SELECT 2, $IP4, $IP6, [$IP4, $IP4], [$IP6, $IP6], ($IP4, 1), ($IP6, 1), '{\"a\" : \"1.2.3.4\", \"b\" : \"2001:db8::102:304\"}'"
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE tbl_column FINAL"
reattach tbl_column
for c in v4 v6 a4 a6 t4 t6 j
do
    dump "SELECT $c FROM tbl_column ORDER BY i"
done
$CLICKHOUSE_CLIENT -q "SELECT i, v4, v6, a4, a6, t4, t6, j FROM tbl_column ORDER BY i"

$CLICKHOUSE_CLIENT -q "DROP TABLE tbl_field"
$CLICKHOUSE_CLIENT -q "DROP TABLE tbl_column"

# Read bytes that are written by hand, independent of the writer above: a `Dynamic(max_types = 0)` column with three
# rows. The part after the type name is the same as in the dump of the `CAST` above: the serialization version, the
# rest of the structure and the prefix of the variant, the discriminator of each row (`00` is the shared variant) and
# the shared variant as the length of each row followed by `<tag><value>`: `28` is the tag of `IPv4`, `29` is the tag
# of `IPv6`.
echo "read"
# 1 column, 3 rows, the name `d`, the type `Dynamic(max_types=0)`.
HEADER="0103""0164""14""44796e616d6963286d61785f74797065733d3029"
STRUCTURE="0100000000000000""00000000000000000000""000000"
IP4_ROWS="05""2804030201""05""28010000ff""05""2800000000"
IP6_ROWS="11""2920010db8000000000000000001020304""11""29ffff0000000000000000000000000001""11""2900000000000000000000000000000000"
for rows in "$IP4_ROWS" "$IP6_ROWS"
do
    $CLICKHOUSE_LOCAL -q "SELECT unhex('${HEADER}${STRUCTURE}${rows}') FORMAT RawBLOB" \
        | $CLICKHOUSE_LOCAL --input-format Native --structure 'd Dynamic(max_types = 0)' \
            -q "SELECT d, dynamicType(d) FROM table"
done
