#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the pyarrow Python module to build the Arrow IPC streams.
#
# The native Arrow IPC reader maps a union to a `Variant` built from the Arrow schema alone, and a
# `Variant` -> `Variant` cast can only append alternatives, never substitute one, so an explicit structure
# naming a different alternative for a branch was rejected on a readable file. That included what the
# ClickHouse Arrow writer itself emits: it stores `IPv6` as `fixed_size_binary(16)`, so a file written from
# `Variant(IPv6, String)` could not be read back with `Variant(IPv6, String)`. Each branch now takes the
# alternative the request forces on it, resolved the way the native ORC reader resolves union branch hints;
# a branch whose correspondence stays ambiguous keeps its decoded type, so no guess is ever made. Children the
# writer stores as one Arrow type, such as `IPv6` and `Int128`, are told apart by the child names it writes.
# A composite branch needs the same shape and a field correspondence the repair cast realises without
# defaulting a target field.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

mkdir -p "${CLICKHOUSE_USER_FILES_UNIQUE}"
trap 'rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"' EXIT
DATA="${CLICKHOUSE_TEST_UNIQUE_NAME}"

echo "--- the union the ClickHouse Arrow writer emits for Variant(IPv6, String) reads back as itself ---"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION file('${DATA}/rt.arrow', Arrow, 'v Variant(IPv6, String)')
        SETTINGS engine_file_truncate_on_insert = 1
        SELECT if(number = 0, CAST(toIPv6('::1'), 'Variant(IPv6, String)'), CAST('text', 'Variant(IPv6, String)'))
        FROM numbers(2)"
${CLICKHOUSE_CLIENT} --query "DESC file('${DATA}/rt.arrow', Arrow)"
${CLICKHOUSE_CLIENT} --query \
    "SELECT v, toTypeName(v) FROM file('${DATA}/rt.arrow', Arrow, 'v Variant(IPv6, String)') ORDER BY toString(v)"

echo "--- for Variant(IntervalDay, String), which it stores as a signed int64 ---"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION file('${DATA}/rt_interval.arrow', Arrow, 'v Variant(IntervalDay, String)')
        SETTINGS engine_file_truncate_on_insert = 1
        SELECT if(number = 0,
                  CAST(toIntervalDay(3), 'Variant(IntervalDay, String)'),
                  CAST('text', 'Variant(IntervalDay, String)'))
        FROM numbers(2)"
${CLICKHOUSE_CLIENT} --query "DESC file('${DATA}/rt_interval.arrow', Arrow)"
${CLICKHOUSE_CLIENT} --query \
    "SELECT v, toTypeName(v) FROM file('${DATA}/rt_interval.arrow', Arrow, 'v Variant(IntervalDay, String)') ORDER BY toString(v)"

echo "--- and for Variant(Date, String) under output_format_arrow_date_as_uint16 ---"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION file('${DATA}/rt_date.arrow', Arrow, 'v Variant(Date, String)')
        SETTINGS engine_file_truncate_on_insert = 1, output_format_arrow_date_as_uint16 = 1
        SELECT if(number = 0,
                  CAST(toDate('2022-01-08'), 'Variant(Date, String)'),
                  CAST('text', 'Variant(Date, String)'))
        FROM numbers(2)"
${CLICKHOUSE_CLIENT} --query "DESC file('${DATA}/rt_date.arrow', Arrow)"
${CLICKHOUSE_CLIENT} --query \
    "SELECT v, toTypeName(v) FROM file('${DATA}/rt_date.arrow', Arrow, 'v Variant(Date, String)') ORDER BY toString(v)"

echo "--- for Variant(Tuple(ip IPv6), String), whose branch it stores as a struct of raw bytes ---"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION file('${DATA}/rt_tuple.arrow', Arrow, 'v Variant(Tuple(ip IPv6), String)')
        SETTINGS engine_file_truncate_on_insert = 1
        SELECT if(number = 0,
                  CAST(CAST(tuple(toIPv6('::1')) AS Tuple(ip IPv6)), 'Variant(Tuple(ip IPv6), String)'),
                  CAST('text', 'Variant(Tuple(ip IPv6), String)'))
        FROM numbers(2)"
${CLICKHOUSE_CLIENT} --query "DESC file('${DATA}/rt_tuple.arrow', Arrow)"
${CLICKHOUSE_CLIENT} --query \
    "SELECT v, toTypeName(v) FROM file('${DATA}/rt_tuple.arrow', Arrow, 'v Variant(Tuple(ip IPv6), String)') ORDER BY toString(v)"

echo "--- for Variant(Array(IPv6), String) ---"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION file('${DATA}/rt_array.arrow', Arrow, 'v Variant(Array(IPv6), String)')
        SETTINGS engine_file_truncate_on_insert = 1
        SELECT if(number = 0,
                  CAST([toIPv6('::1')], 'Variant(Array(IPv6), String)'),
                  CAST('text', 'Variant(Array(IPv6), String)'))
        FROM numbers(2)"
${CLICKHOUSE_CLIENT} --query "DESC file('${DATA}/rt_array.arrow', Arrow)"
${CLICKHOUSE_CLIENT} --query \
    "SELECT v, toTypeName(v) FROM file('${DATA}/rt_array.arrow', Arrow, 'v Variant(Array(IPv6), String)') ORDER BY toString(v)"

echo "--- and for Variant(Map(String, IPv6), String) ---"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION file('${DATA}/rt_map.arrow', Arrow, 'v Variant(Map(String, IPv6), String)')
        SETTINGS engine_file_truncate_on_insert = 1
        SELECT if(number = 0,
                  CAST(map('k', toIPv6('::1')), 'Variant(Map(String, IPv6), String)'),
                  CAST('text', 'Variant(Map(String, IPv6), String)'))
        FROM numbers(2)"
${CLICKHOUSE_CLIENT} --query "DESC file('${DATA}/rt_map.arrow', Arrow)"
${CLICKHOUSE_CLIENT} --query \
    "SELECT v, toTypeName(v) FROM file('${DATA}/rt_map.arrow', Arrow, 'v Variant(Map(String, IPv6), String)') ORDER BY toString(v)"

echo "--- a NULL inside a composite branch requested without Nullable reads as the default, as in a plain column ---"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION file('${DATA}/rt_null.arrow', Arrow,
            't Variant(Tuple(a Nullable(Int32)), String), a Variant(Array(Nullable(Int32)), String), m Variant(Map(String, Nullable(Int32)), String)')
        SETTINGS engine_file_truncate_on_insert = 1
        SELECT CAST(CAST(tuple(NULL), 'Tuple(a Nullable(Int32))'), 'Variant(Tuple(a Nullable(Int32)), String)'),
               CAST(CAST([1, NULL], 'Array(Nullable(Int32))'), 'Variant(Array(Nullable(Int32)), String)'),
               CAST(CAST(map('k', NULL), 'Map(String, Nullable(Int32))'), 'Variant(Map(String, Nullable(Int32)), String)')"
${CLICKHOUSE_CLIENT} --query "
    SELECT * FROM file('${DATA}/rt_null.arrow', Arrow,
        't Variant(Tuple(a Int32), String), a Variant(Array(Int32), String), m Variant(Map(String, Int32), String)')"
echo "--- and is refused with input_format_null_as_default = 0, as in a plain column ---"
${CLICKHOUSE_CLIENT} --query "
    SELECT t FROM file('${DATA}/rt_null.arrow', Arrow, 't Variant(Tuple(a Int32), String)')
    SETTINGS input_format_null_as_default = 0" 2>&1 | grep -oE 'CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN' | head -1

echo "--- a NULL struct inside a composite branch leaves no bytes for its raw-byte field, which reads as the default, as in a plain column ---"
for format in Arrow ArrowStream
do
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION file('${DATA}/rt_null_struct.${format}', ${format},
                'p Tuple(s Nullable(Tuple(ip String))), t Variant(Tuple(s Nullable(Tuple(ip String))), String), a Variant(Array(Nullable(Tuple(ip String))), String), m Variant(Map(String, Nullable(Tuple(ip String))), String)')
            SETTINGS engine_file_truncate_on_insert = 1, output_format_arrow_string_as_string = 0, enable_nullable_tuple_type = 1
            SELECT CAST(tuple(if(number = 0, NULL, tuple(unhex('00000000000000000000000000000001')))), 'Tuple(s Nullable(Tuple(ip String)))') AS p,
                   p, [p.s], map('k', p.s)
            FROM numbers(2)"
    for nullable_tuple in 0 1
    do
        echo "${format}, enable_nullable_tuple_type = ${nullable_tuple}"
        ${CLICKHOUSE_CLIENT} --query "
            SELECT * FROM file('${DATA}/rt_null_struct.${format}', ${format},
                'p Tuple(s Tuple(ip IPv6)), t Variant(Tuple(s Tuple(ip IPv6)), String), a Variant(Array(Tuple(ip IPv6)), String), m Variant(Map(String, Tuple(ip IPv6)), String)')
            SETTINGS enable_nullable_tuple_type = ${nullable_tuple}"
    done
done

echo "--- the keys and values of a Map branch are under no struct, so a defined empty one is parsed as in a plain column ---"
for format in Arrow ArrowStream
do
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION file('${DATA}/rt_map_empty.${format}', ${format}, 'v Variant(Map(String, String), Int32), k Variant(Map(String, Int32), String)')
            SETTINGS engine_file_truncate_on_insert = 1, output_format_arrow_string_as_string = 0
            SELECT CAST(map('empty', '', 'valid', unhex('00000000000000000000000000000001')), 'Variant(Map(String, String), Int32)'),
                   CAST(map('', toInt32(1)), 'Variant(Map(String, Int32), String)')"
    for column in 'v Variant(Map(String, IPv6), Int32)' 'k Variant(Map(IPv6, Int32), String)'
    do
        ${CLICKHOUSE_CLIENT} --query "
            SELECT ${column%% *} FROM file('${DATA}/rt_map_empty.${format}', ${format}, '${column}')
            SETTINGS enable_nullable_tuple_type = 0" 2>&1 | grep -oE 'CANNOT_PARSE_IPV6' | head -1
    done
done

echo "--- there a NULL struct holds the decoded default, so a field reads only where it converts to the requested default, and the branch is refused otherwise ---"
for format in Arrow ArrowStream
do
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION file('${DATA}/rt_null_default.${format}', ${format},
                'p Tuple(x Int32, s Nullable(Tuple(a Int32, e Int8))), t Variant(Tuple(x Int32, s Nullable(Tuple(a Int32, e Int8))), String), a Variant(Array(Nullable(Tuple(a Int32, e Int8))), String), m Variant(Map(String, Nullable(Tuple(a Int32, e Int8))), String)')
            SETTINGS engine_file_truncate_on_insert = 1, enable_nullable_tuple_type = 1
            SELECT CAST(tuple(number, if(number = 0, NULL, tuple(1, 1))), 'Tuple(x Int32, s Nullable(Tuple(a Int32, e Int8)))') AS p, p, [p.s], map('k', p.s)
            FROM numbers(2)"
    fields="a Int64, e Enum8('z' = 0, 'b' = 1)"
    echo "${format}, ${fields}, and the branch's own field x as Nullable(Int32)"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT * FROM file('${DATA}/rt_null_default.${format}', ${format},
            \$\$p Tuple(x Nullable(Int32), s Tuple(${fields})), t Variant(Tuple(x Nullable(Int32), s Tuple(${fields})), String), a Variant(Array(Tuple(${fields})), String), m Variant(Map(String, Tuple(${fields})), String)\$\$)
        SETTINGS enable_nullable_tuple_type = 0"
    for fields in "a Nullable(Int32), e Int8" "a Int32, e Enum8('b' = 1)"
    do
        echo "${format}, ${fields}"
        for column in "t Variant(Tuple(x Int32, s Tuple(${fields})), String)" "a Variant(Array(Tuple(${fields})), String)" "m Variant(Map(String, Tuple(${fields})), String)"
        do
            ${CLICKHOUSE_CLIENT} --query "
                SELECT ${column%% *} FROM file('${DATA}/rt_null_default.${format}', ${format}, \$\$${column}\$\$)
                SETTINGS enable_nullable_tuple_type = 0" 2>&1 | grep -oE 'CANNOT_CONVERT_TYPE' | head -1
        done
    done
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION file('${DATA}/rt_null_valid.${format}', ${format},
                'p Tuple(s Nullable(Tuple(a Nullable(Int32)))), t Variant(Tuple(s Nullable(Tuple(a Nullable(Int32)))), String), a Variant(Array(Nullable(Tuple(a Nullable(Int32)))), String), m Variant(Map(String, Nullable(Tuple(a Nullable(Int32)))), String)')
            SETTINGS engine_file_truncate_on_insert = 1, enable_nullable_tuple_type = 1
            SELECT CAST(tuple(if(number = 0, nullIf(CAST(tuple(7), 'Tuple(a Nullable(Int32))'), CAST(tuple(7), 'Tuple(a Nullable(Int32))')), CAST(tuple(7), 'Tuple(a Nullable(Int32))'))), 'Tuple(s Nullable(Tuple(a Nullable(Int32))))') AS p,
                   p, [p.s], map('k', p.s)
            FROM numbers(2)"
    echo "${format}, a Nullable(Int32) field whose slot under the NULL struct is valid, as Int64"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT * FROM file('${DATA}/rt_null_valid.${format}', ${format},
            'p Tuple(s Tuple(a Int64)), t Variant(Tuple(s Tuple(a Int64)), String), a Variant(Array(Tuple(a Int64)), String), m Variant(Map(String, Tuple(a Int64)), String)')
        SETTINGS enable_nullable_tuple_type = 0"
    echo "${format}, the same field as Nullable(Int64)"
    for column in "t Variant(Tuple(s Tuple(a Nullable(Int64))), String)" "a Variant(Array(Tuple(a Nullable(Int64))), String)" "m Variant(Map(String, Tuple(a Nullable(Int64))), String)"
    do
        ${CLICKHOUSE_CLIENT} --query "
            SELECT ${column%% *} FROM file('${DATA}/rt_null_valid.${format}', ${format}, '${column}')
            SETTINGS enable_nullable_tuple_type = 0" 2>&1 | grep -oE 'CANNOT_CONVERT_TYPE' | head -1
    done
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION file('${DATA}/rt_null_interval.${format}', ${format},
                't Variant(Tuple(s Nullable(Tuple(a Int64))), String), a Variant(Array(Nullable(Tuple(a Int64))), String), m Variant(Map(String, Nullable(Tuple(a Int64))), String)')
            SETTINGS engine_file_truncate_on_insert = 1, enable_nullable_tuple_type = 1
            SELECT p, [p.s], map('k', p.s)
            FROM (SELECT CAST(tuple(if(number = 0, NULL, tuple(toInt64(7)))), 'Tuple(s Nullable(Tuple(a Int64)))') AS p FROM numbers(2))"
    echo "${format}, an Int64 field as Nullable(IntervalDay), a conversion only the column cast implements"
    for column in "t Variant(Tuple(s Tuple(a Nullable(IntervalDay))), String)" "a Variant(Array(Tuple(a Nullable(IntervalDay))), String)" "m Variant(Map(String, Tuple(a Nullable(IntervalDay))), String)"
    do
        ${CLICKHOUSE_CLIENT} --query "
            SELECT ${column%% *} FROM file('${DATA}/rt_null_interval.${format}', ${format}, '${column}')
            SETTINGS enable_nullable_tuple_type = 0" 2>&1 | grep -oE 'CANNOT_CONVERT_TYPE' | head -1
    done
    echo "${format}, a struct the request leaves unchanged beside a widened field is checked as well: it reads as in a plain column"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT p, t FROM file('${DATA}/rt_null_default.${format}', ${format},
            'p Tuple(x Int64, s Tuple(a Int32, e Int8)), t Variant(Tuple(x Int64, s Tuple(a Int32, e Int8)), String)')
        SETTINGS enable_nullable_tuple_type = 0"
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION file('${DATA}/rt_null_unchanged.${format}', ${format},
                't Variant(Tuple(x Int32, s Nullable(Tuple(a Nullable(Int32)))), String), a Variant(Array(Tuple(x Int32, s Nullable(Tuple(a Nullable(Int32))))), String), m Variant(Map(String, Tuple(x Int32, s Nullable(Tuple(a Nullable(Int32))))), String)')
            SETTINGS engine_file_truncate_on_insert = 1, enable_nullable_tuple_type = 1
            SELECT p, [p], map('k', p)
            FROM (SELECT CAST(tuple(number, if(number = 0, nullIf(CAST(tuple(7), 'Tuple(a Nullable(Int32))'), CAST(tuple(7), 'Tuple(a Nullable(Int32))')), CAST(tuple(7), 'Tuple(a Nullable(Int32))'))), 'Tuple(x Int32, s Nullable(Tuple(a Nullable(Int32))))') AS p FROM numbers(2))"
    echo "${format}, and refused where a valid Nullable slot under its NULL struct would read as a value"
    for column in "t Variant(Tuple(x Int64, s Tuple(a Nullable(Int32))), String)" "a Variant(Array(Tuple(x Int64, s Tuple(a Nullable(Int32)))), String)" "m Variant(Map(String, Tuple(x Int64, s Tuple(a Nullable(Int32)))), String)"
    do
        ${CLICKHOUSE_CLIENT} --query "
            SELECT ${column%% *} FROM file('${DATA}/rt_null_unchanged.${format}', ${format}, '${column}')
            SETTINGS enable_nullable_tuple_type = 0" 2>&1 | grep -oE 'CANNOT_CONVERT_TYPE' | head -1
    done
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION file('${DATA}/rt_null_struct_table.${format}', ${format},
                't Variant(Tuple(x Nullable(Tuple(a Int32))), String), a Variant(Array(Nullable(Tuple(a Int32))), String), m Variant(Map(String, Nullable(Tuple(a Int32))), String)')
            SETTINGS engine_file_truncate_on_insert = 1, enable_nullable_tuple_type = 1
            SELECT CAST(tuple(x), 'Tuple(x Nullable(Tuple(a Int32)))'), [x], map('k', x)
            FROM (SELECT if(number = 0, NULL, CAST(tuple(7), 'Tuple(a Int32)')) AS x FROM numbers(2))"
    echo "${format}, a nullable struct in the branch requested as Nullable(Tuple) by a table created with enable_nullable_tuple_type = 1"
    ${CLICKHOUSE_CLIENT} --enable_nullable_tuple_type=1 --query "
        CREATE TABLE null_struct_${format} (t Variant(Tuple(x Nullable(Tuple(a Int32))), String), a Variant(Array(Nullable(Tuple(a Int32))), String), m Variant(Map(String, Nullable(Tuple(a Int32))), String)) ENGINE = Memory"
    for column in t a m
    do
        ${CLICKHOUSE_CLIENT} --enable_nullable_tuple_type=0 --query "
            INSERT INTO null_struct_${format} (${column}) SELECT ${column} FROM file('${DATA}/rt_null_struct_table.${format}', ${format})" 2>&1 | grep -oE 'CANNOT_CONVERT_TYPE' | head -1
    done
done

# usage: round_trip <format> <type> <value>...; writes the values with the native writer and reads them back
round_trip()
{
    local values
    values=$(for value in "${@:3}"; do printf 'CAST(%s, $$%s$$), ' "$value" "$2"; done)
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION file('${DATA}/rt_alike.$1', $1, \$\$v $2\$\$)
            SETTINGS engine_file_truncate_on_insert = 1
            SELECT arrayJoin([${values%, }])"
    ${CLICKHOUSE_CLIENT} --query "DESC file('${DATA}/rt_alike.$1', $1)"
    ${CLICKHOUSE_CLIENT} --query \
        "SELECT v, variantType(v) FROM file('${DATA}/rt_alike.$1', $1, \$\$v $2\$\$) SETTINGS session_timezone = 'UTC'"
}

# The writer stores these alternatives as one Arrow type and names each union child after its type family.
for FORMAT in Arrow ArrowStream; do
    echo "--- ${FORMAT}: union children the writer stores alike are told apart by their names ---"
    round_trip "$FORMAT" 'Variant(IPv6, Int128)' "toIPv6('::1')" 'toInt128(-7)' 'NULL' 'toInt128(42)'
    round_trip "$FORMAT" 'Variant(FixedString(16), IPv6)' "toFixedString('abcdefghijklmnop', 16)" "toIPv6('::2')"
    round_trip "$FORMAT" 'Variant(DateTime, IPv4)' 'toDateTime(1641600000)' "toIPv4('1.2.3.4')"
    # `Variant(Date, UInt16)` is suspicious, and the writer stores `Date` as `uint16` only on request.
    CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --allow_suspicious_variant_types 1 --output_format_arrow_date_as_uint16 1" \
        round_trip "$FORMAT" 'Variant(Date, UInt16)' "toDate('2022-01-08')" 'toUInt16(7)'
done

python3 - "${CLICKHOUSE_USER_FILES_UNIQUE}" <<'PY'
import sys
import pyarrow as pa
import pyarrow.ipc as ipc

out = sys.argv[1]
tids = pa.array([0, 1, 0, 1], type=pa.int8())
offs = pa.array([0, 0, 1, 1], type=pa.int32())
fsb = pa.array([bytes(range(16)), b"\x00" * 15 + b"\x01"], type=pa.binary(16))


def dense(children, names, offsets=offs):
    return pa.UnionArray.from_dense(tids, offsets, children, names)


def dense_not_null(children, names, type_ids, offsets, length):
    # A dense union whose children are declared non-nullable, which `UnionArray.from_dense` cannot
    # express: it makes every child nullable, and a nullable child decodes with a null map, which
    # makes the decoder gather every element. Only non-nullable children reach the layout below.
    union_type = pa.dense_union(
        [pa.field(name, child.type, nullable=False) for name, child in zip(names, children)])
    value_buffers = [pa.array(type_ids, type=pa.int8()).buffers()[1],
                     pa.array(offsets, type=pa.int32()).buffers()[1]]
    # A union has no validity bitmap, but some pyarrow versions still count a leading slot for it.
    padding = [None] * (union_type.num_buffers - len(value_buffers))
    return pa.Array.from_buffers(union_type, length, padding + value_buffers, children=children)


def bool_int8():
    return dense([pa.array([True, False]), pa.array([7, -8], type=pa.int8())], ["b", "i"])


def struct(pairs, nullable=True):
    return pa.StructArray.from_arrays(
        [values for _, _, values in pairs],
        fields=[pa.field(name, type, nullable=nullable) for name, type, _ in pairs])


def inner_union():
    # A union inside a struct inside a union, so the repair recurses into a nested `Variant`.
    return pa.UnionArray.from_dense(
        pa.array([0, 1], type=pa.int8()), pa.array([0, 0], type=pa.int32()),
        [pa.array([b"\x00" * 15 + b"\x01"], type=pa.binary(16)), pa.array(["x"])], ["f", "s"])


columns = {
    # Substitution across signedness, plus the `Bool` / `UInt8` asymmetry: the `int8` branch is the only one
    # that can take `UInt8`, which forces `Bool` onto the `bool` branch.
    "bool_int8": bool_int8(),
    # `Bool` is a custom-named `UInt8`, so the two compare equal and only their names tell them apart.
    "bool_utf8": dense([pa.array([True, False]), pa.array(["x", "y"])], ["b", "s"]),
    # An `int8` branch is never re-declared as `Bool`, although `Bool` is a custom-named `UInt8` and the
    # two compare equal: a value outside 0/1 would come back as `true`.
    "int8_utf8": dense([pa.array([-8, 7], type=pa.int8()), pa.array(["x", "y"])], ["i", "s"]),
    # A raw-byte branch: `fixed_size_binary(16)` reinterpreted as a big integer.
    "fsb_utf8": dense([fsb, pa.array(["x", "y"])], ["f", "s"]),
    # The same, dictionary-encoded, so the branch's values arrive from a DictionaryBatch.
    "dict_fsb_utf8": dense(
        [pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int32()), fsb), pa.array(["x", "y"])],
        ["d", "s"]),
    # A `binary` branch holding text: the raw-byte width sniff declines and the cast text-parses it.
    "text_binary_int32": dense(
        [pa.array([b"::1", b"1.2.3.4"], type=pa.binary()), pa.array([7, 8], type=pa.int32())], ["b", "i"]),
    # The same shape holding a value that is neither 16 raw bytes nor `IPv6` text. Every branch takes an
    # alternative, so the read reaches the value conversion and fails there.
    "unparseable_binary_int32": dense(
        [pa.array([b"not-an-ip", b"1.2.3.4"], type=pa.binary()), pa.array([7, 8], type=pa.int32())],
        ["b", "i"]),
    # A `date32` branch is excluded by design: whether a day number is range-checked, saturated or copied
    # verbatim is decided inside the decoder, from a hint this post-decode repair cannot supply.
    "date32_utf8": dense([pa.array([19000, 19001], type=pa.date32()), pa.array(["x", "y"])], ["d", "s"]),
    # `date64` decodes to `DateTime`, whose only targets are `DateTime` and `DateTime64`, so one of them is
    # its single candidate below, while `uint32` admits two. It has to claim its own, or `uint32` stays ambiguous.
    "uint32_date64": dense(
        [pa.array([7, 8], type=pa.uint32()),
         pa.array([19000 * 86400000, 19001 * 86400000], type=pa.date64())], ["i", "d"]),
    # A `uint32` branch beside a branch that cannot take either of its special targets, so the branch
    # must take them itself: the two encodings the ClickHouse Arrow writer uses for IPv4 and DateTime.
    "uint32_utf8": dense([pa.array([7, 8], type=pa.uint32()), pa.array(["x", "y"])], ["i", "s"]),
    # The same second counts outside a union, to compare that branch against.
    "uint32_flat": pa.array([7, 8, 7, 8], type=pa.uint32()),
    # An Arrow timestamp decodes to DateTime64, and the narrowing DateTime target is refused: the cast
    # would drop sub-second precision and wrap anything outside 1970-2106.
    "ts_utf8": dense([pa.array([19000 * 86400000, 19001 * 86400000], type=pa.timestamp("ms", tz="UTC")),
                      pa.array(["x", "y"])], ["t", "s"]),
    # `duration[s]` decodes to `IntervalSecond`, which no conversion admits, while `int64` admits every
    # interval kind, so the duration branch has to claim `IntervalSecond` itself. Every alternative an
    # `int64` branch can take is numeric, hence the sibling and the suspicious-types setting below.
    "int64_duration": dense(
        [pa.array([7, 8], type=pa.int64()), pa.array([5, 6], type=pa.duration("s"))], ["i", "d"]),
    # Claiming its own alternative is not converting into it: a `Date32` branch stays excluded from
    # substitution and keeps the day numbers the flat column path returns, while its sibling widens.
    "uint32_date32": dense(
        [pa.array([7, 8], type=pa.uint32()), pa.array([19000, 19001], type=pa.date32())], ["i", "d"]),
    # The same day numbers outside a union, to compare that branch against.
    "date32_flat": pa.array([19000, 19001, 19000, 19001], type=pa.date32()),
    # Both branches can only take `UInt8`, so any assignment would put two branches on one alternative.
    "bool_uint8": dense([pa.array([True, False]), pa.array([7, 8], type=pa.uint8())], ["b", "i"]),
    # A branch that takes an alternative beside one that takes none and is not requested either, so the
    # repair is abandoned and the request keeps the message it reports today.
    "bool_date32": dense([pa.array([True, False]), pa.array([19000, 19001], type=pa.date32())], ["b", "d"]),
    # A dense branch whose retained slot the decoder gathers away, so the repair never sees the value 9.
    "retained": dense([pa.array([1, 9, 2], type=pa.int8()), pa.nulls(1)], ["i", "n"],
                      offsets=pa.array([0, 0, 2, 0], type=pa.int32())),
    # A dense branch with non-nullable children, so no child contributes a null map, whose two rows
    # aliasing slot 0 leave slot 1 unreferenced without making the union's child rows outnumber its own.
    # That 2-byte slot must not decide how the referenced 16-byte values are read: it is outside every
    # row's reach, and the Arrow spec leaves its bytes undefined.
    "aliased_retained": dense_not_null(
        [pa.array([b"\x00" * 15 + b"\x01", b"zz", b"\x00" * 15 + b"\x02"], type=pa.binary()),
         pa.array([42], type=pa.int32())],
        ["b", "i"], [0, 0, 0, 1], [0, 0, 2, 0], 4),
    # A composite branch takes an alternative of the same shape, but only under a field correspondence the
    # repair cast realises without inventing a value: a target field the struct does not have would be
    # filled with a default.
    "struct_utf8": dense(
        [pa.StructArray.from_arrays([pa.array([1, 2], type=pa.int32())], fields=[pa.field("a", pa.int32())]),
         pa.array(["x", "y"])], ["t", "s"]),
    # Field names differing from the request only in case, in the reverse order, so pairing them
    # positionally would return each field holding the other's value.
    "struct_ci": dense(
        [struct([("B", pa.int32(), pa.array([1, 2], type=pa.int32())),
                 ("A", pa.int32(), pa.array([3, 4], type=pa.int32()))]),
         pa.array(["x", "y"])], ["t", "s"]),
    # More fields than a request need name, one of them a `date32` the recursion excludes.
    "struct_fields": dense(
        [struct([("a", pa.int32(), pa.array([1, 2], type=pa.int32())),
                 ("b", pa.int32(), pa.array([3, 4], type=pa.int32())),
                 ("d", pa.date32(), pa.array([19000, 19001], type=pa.date32()))]),
         pa.array(["x", "y"])], ["t", "s"]),
    # A `Variant` nested inside a composite inside a `Variant`.
    "struct_nested_union": dense(
        [struct([("v", inner_union().type, inner_union())]), pa.array(["p", "q"])], ["t", "s"]),
    # Two fields differing only in case, which the request distinguishes and names exactly. The branch takes
    # its own alternative and reaches no cast, so nothing may rename its fields onto one name.
    "struct_ci_dup": dense(
        [struct([("A", pa.int32(), pa.array([1, 2], type=pa.int32())),
                 ("a", pa.int32(), pa.array([3, 4], type=pa.int32()))], nullable=False),
         fsb], ["t", "f"]),
    # Two fields that one requested name matches only case-insensitively.
    "struct_ci_amb": dense(
        [struct([("Ab", pa.int32(), pa.array([1, 2], type=pa.int32())),
                 ("aB", pa.int32(), pa.array([3, 4], type=pa.int32()))], nullable=False),
         fsb], ["t", "f"]),
    # Empty field names, so the struct decodes as an unnamed tuple.
    "struct_positional": dense(
        [struct([("", pa.int32(), pa.array([1, 2], type=pa.int32())),
                 ("", pa.int32(), pa.array([3, 4], type=pa.int32()))]),
         pa.array(["x", "y"])], ["t", "s"]),
    # Children of the Arrow `null` type, which hold only NULLs, as a struct field, a list item and a map value.
    "struct_null": dense(
        [struct([("a", pa.null(), pa.nulls(2)),
                 ("l", pa.list_(pa.null()), pa.array([[None], []], type=pa.list_(pa.null()))),
                 ("m", pa.map_(pa.string(), pa.null()),
                  pa.array([[("k", None)], []], type=pa.map_(pa.string(), pa.null())))]),
         pa.array(["x", "y"])], ["t", "s"]),
    # Neither branch prefers a requested alternative and both match both, so nothing is assigned.
    "binary_fsb": dense([pa.array([b"aa", b"bb"], type=pa.binary()), fsb], ["b", "f"]),
    # Two children inferring one type whose names tell nothing apart.
    "fsb_fsb": dense([fsb, fsb], ["a", "b"]),
    # The Arrow child order differs from the sorted `Variant` order, so the repair must map local to global.
    "utf8_int32": dense([pa.array(["x", "y"]), pa.array([1, 2], type=pa.int32())], ["s", "i"]),
    "sparse": pa.UnionArray.from_sparse(
        tids, [pa.array([True, False, True, False]), pa.array([1, 7, 3, -8], type=pa.int8())], ["b", "i"]),
}
columns["nested"] = pa.StructArray.from_arrays(
    [bool_int8()], fields=[pa.field("v", bool_int8().type)])
columns["listed"] = pa.ListArray.from_arrays(pa.array([0, 2, 3, 4, 4]), bool_int8())
# A dictionary of unions under a list and under a struct: the dictionary's values are decoded apart from
# the record batch, while the composite holding them is declared by its Arrow type.
def dict_int32_utf8():
    values = dense([pa.array([7, -3], type=pa.int32()), pa.array(["x", "y"])], ["i", "s"])
    return pa.DictionaryArray.from_arrays(pa.array([2, 1, 0, 3], type=pa.int32()), values)
columns["dict_listed"] = pa.ListArray.from_arrays(pa.array([0, 2, 3, 4, 4]), dict_int32_utf8())
columns["dict_nested"] = pa.StructArray.from_arrays([dict_int32_utf8()], names=["v"])

schema = pa.schema([pa.field(name, column.type) for name, column in columns.items()])
batch = pa.record_batch(list(columns.values()), schema=schema)
for fmt, factory in (("Arrow", ipc.new_file), ("ArrowStream", ipc.new_stream)):
    with factory(f"{out}/unions.{fmt}", schema) as writer:
        writer.write_batch(batch)

# Rows 1 and 2 alias integer slot 0 and leave slot 1 unreferenced: `ColumnVariant` keeps one value per row
# that selects it, in row order, so the decoder has to gather this layout before anything copies ranges of it.
aliased = dense_not_null([pa.array([11, 99, 22], type=pa.int32()), pa.array(["s"])], ["i", "s"],
                         [0, 0, 0, 1], [0, 0, 2, 0], 4)
layouts = {
    "row": pa.array([1, 2, 3, 4], type=pa.int32()),
    "aliased": aliased,
    "dict_aliased": pa.DictionaryArray.from_arrays(pa.array([0, 1, 2, 3], type=pa.int32()), aliased),
    # Two `date32` children named as the writer names `Date` and `Date32`, the first holding days outside
    # the `Date` range.
    "dates": pa.UnionArray.from_dense(
        pa.array([0, 0, 1, 0], type=pa.int8()), pa.array([0, 1, 0, 2], type=pa.int32()),
        [pa.array([-1, 65536, 100], type=pa.date32()), pa.array([-1], type=pa.date32())], ["Date", "Date32"]),
}
schema = pa.schema([pa.field(name, column.type) for name, column in layouts.items()])
batch = pa.record_batch(list(layouts.values()), schema=schema)
for fmt, factory in (("Arrow", ipc.new_file), ("ArrowStream", ipc.new_stream)):
    with factory(f"{out}/layouts.{fmt}", schema) as writer:
        writer.write_batch(batch)
PY

# usage: read_column <column> <requested type> [format] [settings]
read_column()
{
    ${CLICKHOUSE_CLIENT} --query \
        "SELECT $1, toTypeName($1) FROM file('${DATA}/unions.${3:-Arrow}', '${3:-Arrow}', \$\$$1 $2\$\$)${4:+ SETTINGS $4}"
}

# usage: rejected <column> <requested type> [settings]; prints the reported conversion, not merely a failure
rejected()
{
    ${CLICKHOUSE_CLIENT} --query \
        "SELECT $1 FROM file('${DATA}/unions.Arrow', 'Arrow', \$\$$1 $2\$\$)${3:+ SETTINGS $3}" 2>&1 \
        | grep -oE 'Cannot convert type [^.]+\.' | head -1
}

# usage: named_error <column> <requested type>; prints the reported error name, so the arm pins which
# failure is reported and not merely that the read failed
named_error()
{
    ${CLICKHOUSE_CLIENT} --query \
        "SELECT $1 FROM file('${DATA}/unions.Arrow', 'Arrow', \$\$$1 $2\$\$)" 2>&1 \
        | grep -oE '\([A-Z][A-Z0-9_]+\)' | tail -1
}

echo "--- union<bool, int8> as Variant(Bool, UInt8) ---"
read_column bool_int8 'Variant(Bool, UInt8)'
echo "--- union<bool, utf8> as Variant(UInt8, String): Bool and UInt8 differ only by name ---"
read_column bool_utf8 'Variant(UInt8, String)'
echo "--- union<fixed_size_binary(16), utf8> as Variant(Int128, String) ---"
read_column fsb_utf8 'Variant(Int128, String)'
for FORMAT in Arrow ArrowStream; do
    echo "--- ${FORMAT}: union<dictionary<fixed_size_binary(16)>, utf8> as Variant(IPv6, String) ---"
    read_column dict_fsb_utf8 'Variant(IPv6, String)' "$FORMAT"
done
echo "--- a binary branch holding text falls back to text parsing ---"
read_column text_binary_int32 'Variant(IPv6, UInt32)'
echo "--- a retained slot no row selects must not reach the Enum8 repair ---"
read_column retained "Variant(Enum8('a' = 1, 'b' = 2))"
echo "--- nor decide the width of the values that are selected ---"
read_column aliased_retained 'Variant(IPv6, UInt32)'
# `session_timezone` is randomized in CI and `DateTime` renders in it, so the arm pins the zone it prints in.
echo "--- a branch with a single candidate claims its own alternative, which disambiguates its sibling ---"
read_column uint32_date64 'Variant(UInt64, DateTime)' Arrow "session_timezone = 'UTC'"
echo "--- an explicitly zoned DateTime alternative is a relabel, so the branch takes it ---"
read_column uint32_date64 "Variant(UInt64, DateTime('UTC'))"
echo "--- a DateTime64 alternative is what the flat date64 column reaches, so the branch takes it ---"
read_column uint32_date64 "Variant(UInt64, DateTime64(3, 'UTC'))"
echo "--- a uint32 branch takes IPv4, the encoding the writer uses for it ---"
read_column uint32_utf8 'Variant(IPv4, String)'
echo "--- and DateTime, its other writer encoding ---"
read_column uint32_utf8 'Variant(DateTime, String)' Arrow "session_timezone = 'UTC'"
echo "--- and DateTime64, which the flat uint32 column reaches at any scale ---"
read_column uint32_utf8 "Variant(DateTime64(3, 'UTC'), String)"
echo "--- the same seconds the flat column path returns for that request ---"
read_column uint32_flat "DateTime64(3, 'UTC')"
echo "--- and a duration branch claims the alternative its int64 sibling could otherwise take ---"
read_column int64_duration 'Variant(IntervalSecond, Int128)' Arrow "allow_suspicious_variant_types = 1"
echo "--- claiming it is not converting into it: an excluded branch keeps its own values ---"
read_column uint32_date32 'Variant(UInt64, Date32)'
echo "--- which are the values the flat column path returns for the same days ---"
read_column date32_flat 'Date32'
echo "--- the Arrow child order need not be the sorted Variant order ---"
read_column utf8_int32 'Variant(String, UInt32)'
echo "--- a sparse union ---"
read_column sparse 'Variant(Bool, UInt8)'
echo "--- a union under a struct and under a list ---"
read_column nested 'Tuple(v Variant(Bool, UInt8))'
read_column listed 'Array(Variant(Bool, UInt8))'
for FORMAT in Arrow ArrowStream; do
    echo "--- ${FORMAT}: a dictionary of union<int32, utf8> under a list and under a struct, widened to Int64 ---"
    read_column dict_listed 'Array(Variant(Int64, String))' "$FORMAT"
    read_column dict_nested 'Tuple(v Variant(Int64, String))' "$FORMAT"
done

# usage: layout <format> <columns> <structure> [settings]; prints the rows, or the name of the reported error
layout()
{
    local out
    if out=$(${CLICKHOUSE_CLIENT} --query \
        "SELECT $2 FROM file('${DATA}/layouts.$1', '$1', \$\$$3\$\$)${4:+ SETTINGS $4}" 2>&1); then
        echo "$out"
    else
        grep -oE '\([A-Z][A-Z0-9_]+\)' <<< "$out" | tail -1
    fi
}

for FORMAT in Arrow ArrowStream; do
    echo "--- ${FORMAT}: a dictionary of a union whose rows alias a slot, widened to Int64 ---"
    layout "$FORMAT" 'dict_aliased, variantType(dict_aliased)' 'dict_aliased Variant(Int64, String)'
    echo "--- and as decoded ---"
    layout "$FORMAT" 'dict_aliased' 'dict_aliased Variant(Int32, String)'
    echo "--- the same union outside a dictionary, filtered ---"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT row, aliased FROM file('${DATA}/layouts.${FORMAT}', '${FORMAT}', 'row Int32, aliased Variant(Int32, String)')
        WHERE row > 1"
    echo "--- ${FORMAT}: a date32 child is never narrowed to Date, so date32 children named Date and Date32 stay rejected ---"
    layout "$FORMAT" 'dates' 'dates Variant(Date, Date32)' \
        "allow_suspicious_variant_types = 1, date_time_overflow_behavior = 'throw'"
done

echo "--- a struct branch whose fields differ from the request only in case, matched by name ---"
read_column struct_ci 'Variant(Tuple(a Int32, b Int32), String)' Arrow \
    "input_format_arrow_case_insensitive_column_matching = 1"
echo "--- a target tuple may name a subset of the struct's fields, and the rest are projected out ---"
read_column struct_fields 'Variant(Tuple(a Int32), String)'
echo "--- an unnamed target tuple expresses no name expectation, so its fields are paired positionally ---"
read_column struct_fields 'Variant(Tuple(Int32, Int32, Date32), String)'
echo "--- as are the fields of an unnamed struct requested as a named tuple, as in a plain column ---"
read_column struct_positional 'Variant(Tuple(a Int32, b Int32), String)'
echo "--- a Variant nested inside a composite inside a Variant is repaired by the same walk ---"
read_column struct_nested_union 'Variant(Tuple(v Variant(IPv6, String)), String)'
echo "--- a branch already under the requested name keeps fields the request distinguishes by case ---"
read_column struct_ci_dup 'Variant(Tuple(A Int32, a Int32), IPv6)' Arrow \
    "input_format_arrow_case_insensitive_column_matching = 1"
echo "--- and a case-sensitive lookup names each of those two fields exactly, so a widening one reads back ---"
read_column struct_ci_dup 'Variant(Tuple(A Int64, a Int64), IPv6)'
echo "--- as does the case-insensitive one, which prefers the field spelled the same, as in a plain column ---"
read_column struct_ci_dup 'Variant(Tuple(A Int64, a Int64), IPv6)' Arrow \
    "input_format_arrow_case_insensitive_column_matching = 1"
echo "--- a composite branch with children of the Arrow null type reads them as NULL, as in a plain column ---"
read_column struct_null 'Variant(Tuple(a Nullable(Int32), l Array(Nullable(Int32)), m Map(String, Nullable(Int32))), String)'

echo "--- a date32 branch is excluded by design, so this stays rejected ---"
rejected date32_utf8 'Variant(Int32, String)'
echo "--- and the narrowing DateTime64 -> DateTime is refused, so this stays rejected ---"
rejected ts_utf8 'Variant(DateTime, String)'
echo "--- a uint32 branch offered a wider integer beside DateTime64 takes neither ---"
rejected uint32_utf8 "Variant(Int64, DateTime64(3, 'UTC'), String)"
echo "--- two branches may never end up on one alternative ---"
rejected bool_uint8 'Variant(UInt8, String)'
echo "--- an int8 branch is never re-declared as Bool, so this stays rejected ---"
rejected int8_utf8 'Variant(Bool, String)'
echo "--- a target field the struct does not have would be filled with a default, so this stays rejected ---"
rejected struct_utf8 'Variant(Tuple(b Int32), String)'
echo "--- and so does one target field among fields the struct does have ---"
rejected struct_fields 'Variant(Tuple(a Int32, c Int32), String)'
echo "--- the case-insensitive match is the setting's, so by default a case-differing field is rejected ---"
rejected struct_ci 'Variant(Tuple(a Int32, b Int32), String)'
echo "--- and under that setting a field matching two fields only case-insensitively is ambiguous, so it is rejected ---"
rejected struct_ci_amb 'Variant(Tuple(ab Int32), IPv6)' \
    "input_format_arrow_case_insensitive_column_matching = 1"
echo "--- and the date32 exclusion is inherited by the recursion into a struct field ---"
rejected struct_fields 'Variant(Tuple(d Int32), String)'
echo "--- an unnamed target tuple of another arity would drop a field silently, so it is rejected ---"
rejected struct_fields 'Variant(Tuple(Int32), String)'
echo "--- an ambiguous branch gets no alternative, so this stays rejected ---"
rejected binary_fsb 'Variant(IPv6, Int128)'
echo "--- an unassigned branch the request does not name abandons the repair, keeping the message ---"
rejected bool_date32 'Variant(UInt8, String)'
echo "--- children inferring one type whose names tell nothing apart stay rejected ---"
named_error fsb_fsb 'Variant(IPv6, Int128)'
echo "--- and where every branch is assigned, a value that cannot convert is reported as itself ---"
named_error unparseable_binary_int32 'Variant(IPv6, UInt32)'

echo "--- schema inference has no requested type, so it is unaffected ---"
${CLICKHOUSE_CLIENT} --query "DESC file('${DATA}/unions.Arrow', 'Arrow')"
echo "--- and a request that merely extends the decoded Variant leaves every branch as decoded ---"
read_column bool_int8 'Variant(Bool, Int8, String)'
