#!/usr/bin/env python3
"""A fake Microsoft SQL Server for the tests of the `mssql` table function and of the `MSSQL` table engine.

It speaks the Tabular Data Stream protocol (version 7.4) as far as the client of ClickHouse goes:
the pre-login, the TLS handshake inside packets of the protocol, the login, batches of SQL that are answered
from the tables defined below, and the bulk load. It does not interpret SQL: a query is matched with
a few regular expressions, and its `WHERE` is only written to the log, so that a test can see what was sent.

A query that ClickHouse writes for a table has the name of the table in double quotes. Any other query is a query
of a user, which ClickHouse sends as it is: see `resolve_user_query` for the forms that are answered. The batch
that asks `sp_describe_first_result_set` about such a query is answered with the description of its result.

Usage: fake_mssql_server.py --dir DIR --cert CERT --key KEY [--encryption on|off|not_supported] [--packet-size N]
           [--password PASSWORD] [--redirect-to PORT [--redirect-host HOST]]

The port is written to DIR/port, the log to DIR/log.
"""

import argparse
import datetime
import decimal
import os
import re
import socket
import ssl
import struct
import threading
import uuid

PACKET_SQL_BATCH = 0x01
PACKET_RESPONSE = 0x04
PACKET_BULK_LOAD = 0x07
PACKET_LOGIN = 0x10
PACKET_PRELOGIN = 0x12

STATUS_END_OF_MESSAGE = 0x01

ENCRYPT_OFF = 0
ENCRYPT_ON = 1
ENCRYPT_NOT_SUPPORTED = 2

# SQL_Latin1_General_CP1_CI_AS: the code page 1252, the default collation of an English installation.
COLLATION_CP1252 = bytes.fromhex("0904d00034")
# Cyrillic_General_CI_AS: the code page 1251.
COLLATION_CP1251 = bytes.fromhex("1904d00000")
# Latin1_General_100_CI_AS_SC_UTF8: the flag of UTF-8 is set.
COLLATION_UTF8 = bytes.fromhex("0904d02400")
# Japanese_CI_AS: the code page 932, where a character is one or two bytes.
COLLATION_CP932 = bytes.fromhex("1104d00000")

PLP_NULL = 0xFFFFFFFFFFFFFFFF
PLP_UNKNOWN_LENGTH = 0xFFFFFFFFFFFFFFFE

log_lock = threading.Lock()
log_fd = None


def log(text):
    # One write under a lock, so that the lines of concurrent connections do not mix.
    with log_lock:
        os.write(log_fd, (text + "\n").encode())


def decimal_to_units(value, scale):
    """The integer that a decimal number is stored as. Exact, unlike the arithmetic of `decimal`, which rounds to 28 digits."""
    sign, digits, exponent = decimal.Decimal(value).as_tuple()
    units = int("".join(str(digit) for digit in digits)) * 10 ** (exponent + scale)
    return -units if sign else units


def units_to_decimal(units, scale):
    digits = str(abs(units)).rjust(scale + 1, "0")
    return ("-" if units < 0 else "") + (digits[:-scale] + "." + digits[-scale:] if scale else digits)


def utf16(text):
    return text.encode("utf-16-le")


def b_varchar(text):
    data = utf16(text)
    return bytes([len(data) // 2]) + data


def us_varchar(text):
    data = utf16(text)
    return struct.pack("<H", len(data) // 2) + data


# The types. Each one has the bytes of its description in the metadata of a result
# and a function that writes a value of a row; None is NULL.


class Type:
    def __init__(self, info, encode):
        self.info = info
        self.encode = encode


def time_size(scale):
    return 3 if scale <= 2 else (4 if scale <= 4 else 5)


def byte_length_value(data):
    return b"\x00" if data is None else bytes([len(data)]) + data


def int_n(size):
    return Type(
        bytes([0x26, size]),
        lambda v: byte_length_value(None if v is None else v.to_bytes(size, "little", signed=size > 1)),
    )


def bit_n():
    return Type(bytes([0x68, 1]), lambda v: byte_length_value(None if v is None else bytes([v])))


def float_n(size):
    return Type(
        bytes([0x6D, size]), lambda v: byte_length_value(None if v is None else struct.pack("<f" if size == 4 else "<d", v))
    )


def encode_money(value, size):
    units = decimal_to_units(value, 4)
    if size == 4:
        return struct.pack("<i", units)
    # The more significant half goes first.
    return struct.pack("<iI", units >> 32, units & 0xFFFFFFFF)


def money_n(size):
    return Type(bytes([0x6E, size]), lambda v: byte_length_value(None if v is None else encode_money(v, size)))


def encode_datetime(value, size):
    # (days from 1900-01-01, units of the day): 1/300 of a second for `datetime`, minutes for `smalldatetime`.
    days, units = value
    return struct.pack("<iI", days, units) if size == 8 else struct.pack("<HH", days, units)


def datetime_n(size):
    return Type(bytes([0x6F, size]), lambda v: byte_length_value(None if v is None else encode_datetime(v, size)))


def days_from_year_1(date):
    return (date - datetime.date(1, 1, 1)).days


def date_n():
    return Type(bytes([0x28]), lambda v: byte_length_value(None if v is None else days_from_year_1(v).to_bytes(3, "little")))


def encode_time(units, scale):
    return units.to_bytes(time_size(scale), "little")


def time_n(scale):
    return Type(bytes([0x29, scale]), lambda v: byte_length_value(None if v is None else encode_time(v, scale)))


def datetime2_n(scale):
    # A value is (date, units of the day).
    return Type(
        bytes([0x2A, scale]),
        lambda v: byte_length_value(None if v is None else encode_time(v[1], scale) + days_from_year_1(v[0]).to_bytes(3, "little")),
    )


def datetimeoffset_n(scale):
    # A value is (date in UTC, units of the day in UTC, offset in minutes).
    return Type(
        bytes([0x2B, scale]),
        lambda v: byte_length_value(
            None if v is None else encode_time(v[1], scale) + days_from_year_1(v[0]).to_bytes(3, "little") + struct.pack("<h", v[2])
        ),
    )


def guid():
    return Type(bytes([0x24, 16]), lambda v: byte_length_value(None if v is None else uuid.UUID(v).bytes_le))


def decimal_size(precision):
    return 5 if precision <= 9 else (9 if precision <= 19 else (13 if precision <= 28 else 17))


def encode_decimal(value, precision, scale):
    units = decimal_to_units(value, scale)
    return (b"\x01" if units >= 0 else b"\x00") + abs(units).to_bytes(decimal_size(precision) - 1, "little")


def decimal_n(precision, scale):
    return Type(
        bytes([0x6A, decimal_size(precision), precision, scale]),
        lambda v: byte_length_value(None if v is None else encode_decimal(v, precision, scale)),
    )


def short_length_value(data):
    return b"\xff\xff" if data is None else struct.pack("<H", len(data)) + data


def chunked_value(data, chunk_size=None, known_length=True):
    if data is None:
        return struct.pack("<Q", PLP_NULL)
    res = bytearray(struct.pack("<Q", len(data) if known_length else PLP_UNKNOWN_LENGTH))
    chunk_size = chunk_size or max(1, len(data))
    for pos in range(0, len(data), chunk_size):
        chunk = data[pos : pos + chunk_size]
        res += struct.pack("<I", len(chunk))
        res += chunk
    return bytes(res + struct.pack("<I", 0))


def varchar(size, collation=COLLATION_CP1252, type_id=0xA7):
    # A value is the bytes in the code page of the collation.
    return Type(bytes([type_id]) + struct.pack("<H", size) + collation, short_length_value)


def char(size, collation=COLLATION_CP1252):
    return varchar(size, collation, 0xAF)


def nvarchar(size, type_id=0xE7):
    # The size is in bytes: two per character.
    return Type(
        bytes([type_id]) + struct.pack("<H", size) + COLLATION_CP1252,
        lambda v: short_length_value(None if v is None else (v if isinstance(v, bytes) else utf16(v))),
    )


def nchar(size):
    return nvarchar(size, 0xEF)


def varbinary(size, type_id=0xA5):
    return Type(bytes([type_id]) + struct.pack("<H", size), short_length_value)


def binary(size):
    return varbinary(size, 0xAD)


def varchar_max(collation=COLLATION_CP1252, chunk_size=None, known_length=True):
    return Type(bytes([0xA7]) + b"\xff\xff" + collation, lambda v: chunked_value(v, chunk_size, known_length))


def nvarchar_max(chunk_size=None, known_length=True):
    return Type(
        bytes([0xE7]) + b"\xff\xff" + COLLATION_CP1252,
        lambda v: chunked_value(None if v is None else (v if isinstance(v, bytes) else utf16(v)), chunk_size, known_length),
    )


def varbinary_max(chunk_size=None):
    return Type(bytes([0xA5]) + b"\xff\xff", lambda v: chunked_value(v, chunk_size))


def long_value(data):
    # A text pointer of 16 bytes and a timestamp of 8 bytes go before the value.
    return b"\x00" if data is None else b"\x10" + b"\xaa" * 16 + b"\xbb" * 8 + struct.pack("<I", len(data)) + data


def text(collation=COLLATION_CP1252):
    return Type(bytes([0x23]) + struct.pack("<I", 0x7FFFFFFF) + collation + b"\x01" + us_varchar("legacy"), long_value)


def ntext():
    return Type(
        bytes([0x63]) + struct.pack("<I", 0x7FFFFFFE) + COLLATION_CP1252 + b"\x01" + us_varchar("legacy"),
        lambda v: long_value(None if v is None else (v if isinstance(v, bytes) else utf16(v))),
    )


def image():
    return Type(bytes([0x22]) + struct.pack("<I", 0x7FFFFFFF) + b"\x01" + us_varchar("legacy"), long_value)


def xml():
    return Type(bytes([0xF1, 0x00]), lambda v: chunked_value(None if v is None else utf16(v)))


def user_defined_type():
    info = bytes([0xF0]) + b"\xff\xff" + b_varchar("db") + b_varchar("sys") + b_varchar("geography") + us_varchar("Microsoft.SqlServer.Types")
    return Type(info, chunked_value)


def sql_variant():
    # A value is an `int`: the size, the type, the number of bytes of its properties, which is zero, and the value.
    return Type(bytes([0x62]) + struct.pack("<I", 8016), lambda v: struct.pack("<I", 0) if v is None else struct.pack("<IBBi", 6, 0x38, 0, v))


def fixed(type_id, pack):
    # The types without a length prefix, which cannot be NULL.
    return Type(bytes([type_id]), pack)


NULLABLE = 0x0001
UPDATEABLE = 0x0008
IDENTITY = 0x0010
COMPUTED = 0x0020


class Table:
    def __init__(self, columns, rows, error_after_rows=None, raw_response=None):
        # A column is (name, type, flags).
        self.columns = columns
        self.rows = rows
        self.error_after_rows = error_after_rows
        # The bytes to send instead of the rows, for the answers that a real server never gives.
        self.raw_response = raw_response


TABLES = {}

TABLES["numbers"] = Table(
    [("id", fixed(0x38, lambda v: struct.pack("<i", v)), 0), ("name", nvarchar(100), NULLABLE)],
    [(1, "one"), (2, "two"), (3, None), (4, "four"), (5, "five")],
)

# One column per type, in the variants that can be NULL.
TABLES["types"] = Table(
    [
        ("c_tinyint", int_n(1), NULLABLE),
        ("c_smallint", int_n(2), NULLABLE),
        ("c_int", int_n(4), NULLABLE),
        ("c_bigint", int_n(8), NULLABLE),
        ("c_bit", bit_n(), NULLABLE),
        ("c_real", float_n(4), NULLABLE),
        ("c_float", float_n(8), NULLABLE),
        ("c_smallmoney", money_n(4), NULLABLE),
        ("c_money", money_n(8), NULLABLE),
        ("c_decimal_9_2", decimal_n(9, 2), NULLABLE),
        ("c_decimal_18_4", decimal_n(18, 4), NULLABLE),
        ("c_decimal_19_0", decimal_n(19, 0), NULLABLE),
        ("c_decimal_38_10", decimal_n(38, 10), NULLABLE),
        ("c_date", date_n(), NULLABLE),
        ("c_time_0", time_n(0), NULLABLE),
        ("c_time_7", time_n(7), NULLABLE),
        ("c_datetime2_0", datetime2_n(0), NULLABLE),
        ("c_datetime2_3", datetime2_n(3), NULLABLE),
        ("c_datetime2_7", datetime2_n(7), NULLABLE),
        ("c_datetimeoffset_7", datetimeoffset_n(7), NULLABLE),
        ("c_datetime", datetime_n(8), NULLABLE),
        ("c_smalldatetime", datetime_n(4), NULLABLE),
        ("c_guid", guid(), NULLABLE),
    ],
    [
        (
            255,
            -32768,
            -2147483648,
            -9223372036854775808,
            1,
            1.5,
            -2.25,
            "-214748.3648",
            "922337203685477.5807",
            "-1234567.89",
            "12345678901234.5678",
            "9999999999999999999",
            "-1234567890123456789012345678.0123456789",
            datetime.date(2024, 2, 29),
            86399,
            863999999999,
            (datetime.date(2024, 2, 29), 86399),
            (datetime.date(2024, 2, 29), 45296789),
            (datetime.date(1, 1, 1), 0),
            # 2024-02-29 23:30:00.1234567 +05:30 is 18:00:00.1234567 UTC.
            (datetime.date(2024, 2, 29), 648001234567, 330),
            # 2024-02-29 12:34:56.997: the tick 299 of the second.
            (45349, (12 * 3600 + 34 * 60 + 56) * 300 + 299),
            # 2024-02-29 12:34.
            (45349, 12 * 60 + 34),
            "01234567-89ab-cdef-0123-456789abcdef",
        ),
        (
            0,
            32767,
            2147483647,
            9223372036854775807,
            0,
            -0.0,
            1e300,
            "214748.3647",
            "-922337203685477.5808",
            "0.01",
            "-0.0001",
            "-1",
            "0.0000000001",
            datetime.date(9999, 12, 31),
            0,
            0,
            (datetime.date(1900, 1, 1), 0),
            (datetime.date(1969, 12, 31), 86399999),
            (datetime.date(9999, 12, 31), 863999999999),
            (datetime.date(1970, 1, 1), 0, -720),
            # 1753-01-01 00:00:00.003: one tick.
            (-53690, 1),
            # 1900-01-01 00:00.
            (0, 0),
            "ffffffff-ffff-ffff-ffff-ffffffffffff",
        ),
        (None,) * 23,
    ],
)

# The types without a length prefix, as a real server sends the columns that are declared NOT NULL.
TABLES["fixed_types"] = Table(
    [
        ("c_tinyint", fixed(0x30, lambda v: struct.pack("<B", v)), 0),
        ("c_bit", fixed(0x32, lambda v: struct.pack("<B", v)), 0),
        ("c_smallint", fixed(0x34, lambda v: struct.pack("<h", v)), 0),
        ("c_int", fixed(0x38, lambda v: struct.pack("<i", v)), 0),
        ("c_bigint", fixed(0x7F, lambda v: struct.pack("<q", v)), 0),
        ("c_real", fixed(0x3B, lambda v: struct.pack("<f", v)), 0),
        ("c_float", fixed(0x3E, lambda v: struct.pack("<d", v)), 0),
        ("c_smallmoney", fixed(0x7A, lambda v: encode_money(v, 4)), 0),
        ("c_money", fixed(0x3C, lambda v: encode_money(v, 8)), 0),
        ("c_datetime", fixed(0x3D, lambda v: encode_datetime(v, 8)), 0),
        ("c_smalldatetime", fixed(0x3A, lambda v: encode_datetime(v, 4)), 0),
    ],
    [(7, 1, -7, -70000, -7000000000, 0.25, 0.125, "-1.5", "1.0001", (45349, 300), (65535, 1439))],
)

TABLES["strings"] = Table(
    [
        ("id", int_n(4), 0),
        ("c_varchar", varchar(100), NULLABLE),
        ("c_char", char(8), NULLABLE),
        ("c_varchar_1251", varchar(100, COLLATION_CP1251), NULLABLE),
        ("c_varchar_utf8", varchar(100, COLLATION_UTF8), NULLABLE),
        ("c_nvarchar", nvarchar(200), NULLABLE),
        ("c_nchar", nchar(8), NULLABLE),
        ("c_varbinary", varbinary(100), NULLABLE),
        ("c_binary", binary(4), NULLABLE),
        ("c_varchar_max", varchar_max(chunk_size=3), NULLABLE),
        ("c_nvarchar_max", nvarchar_max(chunk_size=3, known_length=False), NULLABLE),
        ("c_varbinary_max", varbinary_max(chunk_size=2), NULLABLE),
        ("c_text", text(), NULLABLE),
        ("c_ntext", ntext(), NULLABLE),
        ("c_image", image(), NULLABLE),
        ("c_xml", xml(), NULLABLE),
        ("c_udt", user_defined_type(), NULLABLE),
    ],
    [
        (
            1,
            # "€ café Ÿ" in the code page 1252.
            bytes.fromhex("8020636166e9209f"),
            b"ab      ",
            # "Привет" in the code page 1251.
            bytes.fromhex("cff0e8e2e5f2"),
            "Grüße, 世界".encode(),
            "Ünïcödé 😀",
            "ab  ",
            b"\x00\x01\xff",
            b"\xde\xad\xbe\xef",
            b"chunked \xe9",
            "chunked 😀 text",
            b"\x00\x01\x02\x03\x04",
            b"legacy \xfc",
            "legacy 世界",
            b"\xff\x00\xff",
            "<a>ü</a>",
            b"\xe6\x10\x00\x00\x01\x0c",
        ),
        # Empty values are not NULL. A surrogate without its pair is replaced.
        (2, b"", b"        ", b"", b"", b"\x3d\xd8\x41\x00", "", b"", b"\x00\x00\x00\x00", b"", "", b"", b"", "", b"", "", b""),
        (3,) + (None,) * 16,
    ],
)

TABLES["big"] = Table(
    [("id", int_n(4), 0), ("payload", nvarchar_max(chunk_size=7000), NULLABLE)],
    [(i, ("row %d " % i) + "x" * (20000 if i % 100 == 0 else 20)) for i in range(1000)],
)


def text_for_pieces(padding):
    return "x" * padding + "".join("😀é世%d" % i for i in range(400))


def japanese_text_for_pieces(padding):
    # In the code page 932, "ソ" and "表" are two bytes whose second one is 0x5C, in the range of ASCII,
    # "あ" is two bytes above ASCII, and "ｱ" is one byte above ASCII.
    return ("x" * padding + "".join("ソ表ｱあ%d" % i for i in range(400))).encode("cp932")


# Texts of a few kilobytes in every layout of a value, which a small packet size cuts into many pieces. A row begins with
# a padding of its own size, so the packets end at every offset inside the characters of several bytes. The chunks have
# an odd size, so they end inside the characters as well.
# The last rows are texts that end inside a character: a surrogate without its pair, a half of a code unit of UTF-16,
# the first byte of a character of two bytes.
TABLES["pieces"] = Table(
    [
        ("id", int_n(4), 0),
        ("c_nvarchar", nvarchar(8000), NULLABLE),
        ("c_nvarchar_max", nvarchar_max(chunk_size=333, known_length=False), NULLABLE),
        ("c_ntext", ntext(), NULLABLE),
        ("c_varchar_932", varchar(8000, COLLATION_CP932), NULLABLE),
        ("c_varchar_max_932", varchar_max(COLLATION_CP932, chunk_size=333), NULLABLE),
        ("c_text_932", text(COLLATION_CP932), NULLABLE),
        ("c_varchar_max_utf8", varchar_max(COLLATION_UTF8, chunk_size=333), NULLABLE),
    ],
    [
        (
            padding,
            text_for_pieces(padding),
            text_for_pieces(padding),
            text_for_pieces(padding),
            japanese_text_for_pieces(padding),
            japanese_text_for_pieces(padding),
            japanese_text_for_pieces(padding),
            text_for_pieces(padding).encode(),
        )
        for padding in range(8)
    ]
    + [
        (
            100 + padding,
            utf16(text_for_pieces(padding)) + b"\x3d\xd8",
            utf16(text_for_pieces(padding)) + b"\x3d\xd8",
            utf16(text_for_pieces(padding)) + b"\x41",
            japanese_text_for_pieces(padding) + b"\x83",
            japanese_text_for_pieces(padding) + b"\x83",
            japanese_text_for_pieces(padding) + b"\x83",
            text_for_pieces(padding).encode() + b"\xe4\xb8",
        )
        for padding in range(2)
    ],
)


def make_large_value_table():
    # One value of 24 MiB in UTF-16, in one chunk. It is made when it is asked for.
    return Table([("id", int_n(4), 0), ("payload", nvarchar_max(), NULLABLE)], [(1, "ю" * (12 * 1024 * 1024))])


LAZY_TABLES = {"large_value": make_large_value_table}

TABLES["error_after_rows"] = Table(TABLES["numbers"].columns, TABLES["numbers"].rows, error_after_rows=2)

TABLES["variant"] = Table([("id", int_n(4), 0), ("v", sql_variant(), NULLABLE)], [(1, None), (2, 7), (3, None), (4, -1)])

# What the bulk load is tested with: the columns of the types that a real server reports for a table.
TABLES["sink"] = Table(
    [
        ("id", fixed(0x38, lambda v: struct.pack("<i", v)), UPDATEABLE | IDENTITY),
        ("c_tinyint", int_n(1), NULLABLE | UPDATEABLE),
        ("c_bigint", int_n(8), NULLABLE | UPDATEABLE),
        ("c_bit", bit_n(), NULLABLE | UPDATEABLE),
        ("c_real", float_n(4), NULLABLE | UPDATEABLE),
        ("c_float", float_n(8), NULLABLE | UPDATEABLE),
        ("c_smallmoney", money_n(4), NULLABLE | UPDATEABLE),
        ("c_money", money_n(8), NULLABLE | UPDATEABLE),
        ("c_decimal", decimal_n(38, 10), NULLABLE | UPDATEABLE),
        ("c_date", date_n(), NULLABLE | UPDATEABLE),
        ("c_time", time_n(7), NULLABLE | UPDATEABLE),
        ("c_datetime2", datetime2_n(7), NULLABLE | UPDATEABLE),
        ("c_datetimeoffset", datetimeoffset_n(3), NULLABLE | UPDATEABLE),
        ("c_datetime", datetime_n(8), NULLABLE | UPDATEABLE),
        ("c_smalldatetime", datetime_n(4), NULLABLE | UPDATEABLE),
        ("c_guid", guid(), NULLABLE | UPDATEABLE),
        ("c_varchar", varchar(100), NULLABLE | UPDATEABLE),
        ("c_nvarchar", nvarchar_max(), NULLABLE | UPDATEABLE),
        ("c_varbinary", varbinary(100), NULLABLE | UPDATEABLE),
        ("c_computed", int_n(4), NULLABLE | COMPUTED),
    ],
    [],
)


def add_hostile_tables():
    """The answers that a real server never gives: a client has to refuse them without harm."""

    def table(column_type, response):
        columns = [("v", column_type, NULLABLE)]
        return Table(columns, [], raw_response=token_metadata(columns) + response)

    # A chunk of a value that claims 4 GiB, and a legacy large value that claims the same; a few bytes follow.
    TABLES["hostile_chunk"] = table(nvarchar_max(), bytes([0xD1]) + struct.pack("<QI", 20, 0xFFFFFFF0) + b"abcd")
    TABLES["hostile_text"] = table(text(), bytes([0xD1, 0x10]) + b"\xaa" * 16 + b"\xbb" * 8 + struct.pack("<I", 0xFFFFFFFF) + b"abcd")
    # A string that is longer than the rest of the response.
    TABLES["hostile_string"] = table(nvarchar(100), bytes([0xD1]) + struct.pack("<H", 60000) + b"ab")
    # Values of fixed-size types with a wrong size.
    TABLES["hostile_decimal"] = table(decimal_n(9, 2), bytes([0xD1, 3, 1, 2, 3]) + token_done())
    TABLES["hostile_int"] = table(int_n(4), bytes([0xD1, 8]) + b"\x01" * 8 + token_done())
    # A time of day of 25 hours.
    TABLES["hostile_time"] = table(time_n(0), bytes([0xD1, 3]) + (90000).to_bytes(3, "little") + token_done())
    # A token that does not exist.
    TABLES["hostile_token"] = table(int_n(4), bytes([0x01, 0x02, 0x03]))
    # A description of nine columns, then a description of no columns, and a row with a bitmap of `NULL` values,
    # which is empty then.
    columns = [("v%d" % i, int_n(4), NULLABLE) for i in range(9)]
    TABLES["hostile_bitmap"] = Table(
        columns, [], raw_response=token_metadata(columns) + bytes([0x81]) + struct.pack("<H", 0) + bytes([0xD2]) + token_done()
    )
    # A row before any description of the columns.
    TABLES["hostile_row"] = Table([("v", int_n(4), NULLABLE)], [], raw_response=bytes([0xD1, 4, 1, 0, 0, 0]) + token_done())

    # Wrong descriptions of the columns: they are sent to any query, to the one for the structure too.
    TABLES["hostile_columns"] = Table([], [], raw_response=bytes([0x81]) + struct.pack("<H", 5000))
    TABLES["hostile_type"] = Table([], [], raw_response=bytes([0x81]) + struct.pack("<HIH", 1, 0, 0) + bytes([0x99]) + b_varchar("v"))
    TABLES["hostile_scale"] = Table([], [], raw_response=bytes([0x81]) + struct.pack("<HIH", 1, 0, 0) + bytes([0x2A, 9]) + b_varchar("v"))
    TABLES["hostile_precision"] = Table(
        [], [], raw_response=bytes([0x81]) + struct.pack("<HIH", 1, 0, 0) + bytes([0x6A, 17, 77, 0]) + b_varchar("v")
    )
    # Not hostile, but rare: a statement that fails without a message, which only the status of its completion tells.
    TABLES["error_without_message"] = Table(
        TABLES["numbers"].columns, [], raw_response=token_metadata(TABLES["numbers"].columns) + token_done(0x02)
    )
    # A packet whose size is less than the size of its header.
    TABLES["hostile_packet"] = Table([], [], raw_response=None)


def token_done(status=0, row_count=0, token=0xFD):
    # The flag 0x10 tells that the number of rows is valid, 0x02 that there was an error.
    return bytes([token]) + struct.pack("<HHQ", status, 0, row_count)


def tokens_end_of_procedure(row_count):
    # The end of a statement inside a procedure (more follows), the status that the procedure returns, and its end.
    return token_done(0x11, row_count, 0xFF) + bytes([0x79]) + struct.pack("<i", 0) + token_done(0, 0, 0xFE)


def token_error(number, message, severity=16):
    body = struct.pack("<iBB", number, 1, severity) + us_varchar(message) + b_varchar("fake") + b_varchar("") + struct.pack("<i", 1)
    return bytes([0xAA]) + struct.pack("<H", len(body)) + body


def token_env_change(change_type, new_value, old_value):
    body = bytes([change_type]) + new_value + old_value
    return bytes([0xE3]) + struct.pack("<H", len(body)) + body


def token_metadata(columns):
    res = bytes([0x81]) + struct.pack("<H", len(columns))
    for name, column_type, flags in columns:
        res += struct.pack("<IH", 0, flags) + column_type.info + b_varchar(name)
    return res


def token_row(columns, row):
    if any(value is None for value in row):
        # The format with a bitmap of NULL values, which omits them.
        bitmap = bytearray((len(row) + 7) // 8)
        for i, value in enumerate(row):
            if value is None:
                bitmap[i // 8] |= 1 << (i % 8)
        res = bytes([0xD2]) + bytes(bitmap)
        for (_, column_type, _), value in zip(columns, row):
            if value is not None:
                res += column_type.encode(value)
        return res

    res = bytes([0xD1])
    for (_, column_type, _), value in zip(columns, row):
        res += column_type.encode(value)
    return res


# The columns of the result of `sp_describe_first_result_set`: the first ones and the last ones of a real server.
DESCRIPTION_COLUMNS = [
    ("is_hidden", fixed(0x32, lambda v: bytes([v])), 0),
    ("column_ordinal", fixed(0x38, lambda v: struct.pack("<i", v)), 0),
    ("name", nvarchar(256), NULLABLE),
    ("is_nullable", fixed(0x32, lambda v: bytes([v])), 0),
    ("system_type_id", fixed(0x38, lambda v: struct.pack("<i", v)), 0),
    ("system_type_name", nvarchar(512), NULLABLE),
    ("max_length", fixed(0x34, lambda v: struct.pack("<h", v)), 0),
    ("precision", fixed(0x30, lambda v: bytes([v])), 0),
    ("scale", fixed(0x30, lambda v: bytes([v])), 0),
    ("collation_name", nvarchar(256), NULLABLE),
    ("tds_type_id", fixed(0x38, lambda v: struct.pack("<i", v)), 0),
    ("tds_length", fixed(0x38, lambda v: struct.pack("<i", v)), 0),
    ("tds_collation_id", int_n(4), NULLABLE),
    ("tds_collation_sort_id", int_n(1), NULLABLE),
]


def describe_column(ordinal, column):
    """A row of the result of `sp_describe_first_result_set` for a column, as a real server describes its type."""
    name, column_type, flags = column
    info = column_type.info
    type_id = info[0]
    fixed_sizes = {0x30: 1, 0x32: 1, 0x34: 2, 0x38: 4, 0x3A: 4, 0x3B: 4, 0x3C: 8, 0x3D: 8, 0x3E: 8, 0x7A: 4, 0x7F: 8}
    length, precision, scale, collation = 0, 0, 0, None
    if type_id in fixed_sizes:
        length = fixed_sizes[type_id]
    elif type_id in (0x24, 0x26, 0x68, 0x6D, 0x6E, 0x6F):
        length = info[1]
    elif type_id in (0x6A, 0x6C):
        # The size is the largest one for any precision.
        length, precision, scale = 17, info[2], info[3]
    elif type_id == 0x28:
        length = 3
    elif type_id in (0x29, 0x2A, 0x2B):
        scale = info[1]
        length = time_size(scale) + {0x29: 0, 0x2A: 3, 0x2B: 5}[type_id]
    elif type_id in (0xA5, 0xAD):
        length = struct.unpack("<H", info[1:3])[0]
    elif type_id in (0xA7, 0xAF, 0xE7, 0xEF):
        length = struct.unpack("<H", info[1:3])[0]
        collation = info[3:8]
    elif type_id in (0x23, 0x63):
        length = struct.unpack("<I", info[1:5])[0]
        collation = info[5:10]
    elif type_id == 0x22:
        length = struct.unpack("<I", info[1:5])[0]
    elif type_id == 0x62:
        length = 8009
    elif type_id == 0xF1:
        length = 8100
    elif type_id == 0xF0:
        length = 65535
    collation_id, collation_sort_id = (None, None) if collation is None else struct.unpack("<iB", collation)
    return (
        0,
        ordinal,
        # A column without a name.
        name or None,
        1 if flags & NULLABLE else 0,
        type_id,
        None,
        0,
        precision,
        scale,
        None,
        type_id,
        length,
        collation_id,
        collation_sort_id,
    )


def parse_string_expression(text):
    """The value of the expression that ClickHouse writes a text as: an empty `nvarchar(max)` and then,
    after ` + `, string constants and `NCHAR` of the characters that cannot be inside a constant."""
    prefix = "CAST(N'' AS nvarchar(max))"
    if not text.startswith(prefix):
        raise ValueError("unexpected expression")
    pos = len(prefix)
    res = []
    character = re.compile(r" \+ NCHAR\((\d+)\)")
    while pos < len(text):
        match = character.match(text, pos)
        if match:
            res.append(chr(int(match.group(1))))
            pos = match.end()
        elif text.startswith(" + N'", pos):
            pos += 5
            while True:
                end = text.index("'", pos)
                res.append(text[pos:end])
                if not text.startswith("''", end):
                    pos = end + 1
                    break
                res.append("'")
                pos = end + 2
        else:
            raise ValueError("unexpected expression at %d" % pos)
    return "".join(res)


# The stored procedures: every one returns the rows of a table.
PROCEDURES = {"dbo.get_numbers": "numbers"}


class QueryError(Exception):
    def __init__(self, number, message):
        super().__init__(message)
        self.number = number
        self.message = message


def resolve_select(query, common_tables):
    """The columns and the rows of `SELECT [TOP n] <* | items> FROM [dbo.]<table> [WHERE ...]`. An item is the name
    of a column or an integer, both with an optional `AS <name>`: an integer without it is a column without a name.
    The `WHERE` is not interpreted."""
    match = re.fullmatch(r"SELECT\s+(?:TOP\s+(\d+)\s+)?(.*?)\s+FROM\s+(?:dbo\.)?(\w+)(\s+WHERE\s.*)?", query, re.DOTALL | re.IGNORECASE)
    if not match:
        raise QueryError(102, "Incorrect syntax.")

    table_name = match.group(3)
    if table_name in common_tables:
        columns, rows = common_tables[table_name]
    else:
        table = TABLES.get(table_name)
        if table is None and table_name in LAZY_TABLES:
            table = LAZY_TABLES[table_name]()
        if table is None:
            raise QueryError(208, "Invalid object name '%s'." % table_name)
        columns, rows = table.columns, table.rows

    if match.group(2).strip() != "*":
        names = [name for name, _, _ in columns]
        selected_columns = []
        getters = []
        for item in match.group(2).split(","):
            item_match = re.fullmatch(r"\s*(\w+)(?:\s+AS\s+(\w+))?\s*", item, re.IGNORECASE)
            if not item_match:
                raise QueryError(102, "Incorrect syntax.")
            source, alias = item_match.groups()
            if source.isdigit():
                selected_columns.append((alias or "", fixed(0x38, lambda v: struct.pack("<i", v)), 0))
                getters.append(lambda row, value=int(source): value)
            elif source in names:
                position = names.index(source)
                selected_columns.append((alias or source, columns[position][1], columns[position][2]))
                getters.append(lambda row, position=position: row[position])
            else:
                raise QueryError(207, "Invalid column name '%s'." % source)
        columns = selected_columns
        rows = [tuple(getter(row) for getter in getters) for row in rows]

    if match.group(1):
        rows = rows[: int(match.group(1))]
    return columns, rows


def resolve_user_query(text):
    """What a query of a user returns: (columns, rows, whether it is a call of a procedure). The forms that are answered:
    - `SELECT ...` as `resolve_select` takes it, then an optional `ORDER BY <name> [DESC]`, an optional `OPTION (...)`
      and an optional semicolon;
    - the same after `WITH <name> AS (<SELECT>)`, where the outer `SELECT` reads `<name>`;
    - `EXEC <procedure>`;
    - `SET <option> <value>`, a statement without a result set."""
    query = text.strip()
    if query.endswith(";"):
        query = query[:-1].rstrip()

    match = re.fullmatch(r"EXEC\s+([\w.]+)", query, re.IGNORECASE)
    if match:
        table = TABLES.get(PROCEDURES.get(match.group(1)))
        if table is None:
            raise QueryError(2812, "Could not find stored procedure '%s'." % match.group(1))
        return table.columns, table.rows, True

    if re.fullmatch(r"SET\s+\w+\s+\w+", query, re.IGNORECASE):
        return [], [], False

    query = re.sub(r"\s+OPTION\s*\(.*\)$", "", query, flags=re.DOTALL | re.IGNORECASE)

    order = re.search(r"\s+ORDER\s+BY\s+(\w+)(\s+DESC)?$", query, re.IGNORECASE)
    if order:
        query = query[: order.start()]

    common_tables = {}
    match = re.fullmatch(r"WITH\s+(\w+)\s+AS\s+\((.*)\)\s+(SELECT\s.*)", query, re.DOTALL | re.IGNORECASE)
    if match:
        common_tables[match.group(1)] = resolve_select(match.group(2), {})
        query = match.group(3)

    columns, rows = resolve_select(query, common_tables)

    if order:
        names = [name for name, _, _ in columns]
        if order.group(1) not in names:
            raise QueryError(207, "Invalid column name '%s'." % order.group(1))
        position = names.index(order.group(1))
        rows = sorted(rows, key=lambda row: row[position], reverse=bool(order.group(2)))

    return columns, rows, False


class ConnectionClosed(Exception):
    pass


class Reader:
    """Reads the values of the bulk load, to log what the client has sent."""

    def __init__(self, data):
        self.data = data
        self.pos = 0

    def read(self, size):
        if self.pos + size > len(self.data):
            raise ValueError("the bulk load is cut")
        res = self.data[self.pos : self.pos + size]
        self.pos += size
        return res

    def unpack(self, fmt):
        return struct.unpack(fmt, self.read(struct.calcsize(fmt)))[0]

    def eof(self):
        return self.pos >= len(self.data)


def format_date(days):
    return (datetime.date(1, 1, 1) + datetime.timedelta(days=days)).isoformat()


def format_time(units, scale):
    seconds, fraction = divmod(units, 10**scale)
    res = "%02d:%02d:%02d" % (seconds // 3600, seconds // 60 % 60, seconds % 60)
    return res + (".%0*d" % (scale, fraction) if scale else "")


def read_bulk_type(reader):
    """Returns a description of the type and a function that reads a value as text."""
    type_id = reader.unpack("<B")

    def byte_length(decode):
        def read(r):
            size = r.unpack("<B")
            return "NULL" if size == 0 else decode(r.read(size))

        return read

    if type_id == 0x26:
        size = reader.unpack("<B")
        return "intn(%d)" % size, byte_length(lambda d: str(int.from_bytes(d, "little", signed=len(d) > 1)))
    if type_id == 0x68:
        reader.unpack("<B")
        return "bitn", byte_length(lambda d: str(d[0]))
    if type_id == 0x6D:
        size = reader.unpack("<B")
        return "fltn(%d)" % size, byte_length(lambda d: repr(struct.unpack("<f" if len(d) == 4 else "<d", d)[0]))
    if type_id == 0x6E:
        size = reader.unpack("<B")

        def decode_money(d):
            if len(d) == 4:
                units = struct.unpack("<i", d)[0]
            else:
                high, low = struct.unpack("<iI", d)
                units = (high << 32) | low
            return units_to_decimal(units, 4)

        return "moneyn(%d)" % size, byte_length(decode_money)
    if type_id == 0x6F:
        size = reader.unpack("<B")
        return "datetimn(%d)" % size, byte_length(lambda d: str(struct.unpack("<iI" if len(d) == 8 else "<HH", d)))
    if type_id == 0x28:
        return "date", byte_length(lambda d: format_date(int.from_bytes(d, "little")))
    if type_id == 0x29:
        scale = reader.unpack("<B")
        return "time(%d)" % scale, byte_length(lambda d: format_time(int.from_bytes(d, "little"), scale))
    if type_id == 0x2A:
        scale = reader.unpack("<B")
        size = time_size(scale)
        return "datetime2(%d)" % scale, byte_length(
            lambda d: format_date(int.from_bytes(d[size:], "little")) + " " + format_time(int.from_bytes(d[:size], "little"), scale)
        )
    if type_id == 0x2B:
        scale = reader.unpack("<B")
        size = time_size(scale)
        return "datetimeoffset(%d)" % scale, byte_length(
            lambda d: format_date(int.from_bytes(d[size : size + 3], "little"))
            + " "
            + format_time(int.from_bytes(d[:size], "little"), scale)
            + " offset %d" % struct.unpack("<h", d[size + 3 :])[0]
        )
    if type_id == 0x24:
        reader.unpack("<B")
        return "guid", byte_length(lambda d: str(uuid.UUID(bytes_le=d)))
    if type_id in (0x6A, 0x6C):
        reader.unpack("<B")
        precision = reader.unpack("<B")
        scale = reader.unpack("<B")

        def decode_decimal(d):
            units = int.from_bytes(d[1:], "little")
            return units_to_decimal(units if d[0] else -units, scale)

        return "decimal(%d,%d)" % (precision, scale), byte_length(decode_decimal)
    if type_id in (0xE7, 0xA5):
        size = reader.unpack("<H")
        if type_id == 0xE7:
            reader.read(5)
        if size != 0xFFFF:
            raise ValueError("a type with a limited size in the bulk load")

        def read_chunked(r):
            total = r.unpack("<Q")
            if total == PLP_NULL:
                return "NULL"
            # A real server reads a bulk load with the actual size here as a broken stream.
            if total != PLP_UNKNOWN_LENGTH:
                raise ValueError("the size of a value in chunks is not sent as unknown")
            data = b""
            while True:
                chunk_size = r.unpack("<I")
                if chunk_size == 0:
                    break
                data += r.read(chunk_size)
            return repr(data.decode("utf-16-le")) if type_id == 0xE7 else data.hex()

        return "nvarchar(max)" if type_id == 0xE7 else "varbinary(max)", read_chunked
    raise ValueError("unexpected type 0x%02X in the bulk load" % type_id)


def log_bulk_load(data):
    reader = Reader(data)
    if reader.unpack("<B") != 0x81:
        raise ValueError("the bulk load does not begin with the metadata")

    readers = []
    for _ in range(reader.unpack("<H")):
        reader.unpack("<I")
        flags = reader.unpack("<H")
        type_name, read_value = read_bulk_type(reader)
        name = reader.read(reader.unpack("<B") * 2).decode("utf-16-le")
        log("bulk column: %s %s flags 0x%02X" % (name, type_name, flags))
        readers.append(read_value)

    num_rows = 0
    while True:
        token = reader.unpack("<B")
        if token == 0xFD:
            break
        if token != 0xD1:
            raise ValueError("unexpected token 0x%02X in the bulk load" % token)
        log("bulk row: " + ", ".join(read_value(reader) for read_value in readers))
        num_rows += 1
    return num_rows


class Session:
    def __init__(self, sock, args, tls_context):
        self.sock = sock
        self.args = args
        self.tls_context = tls_context
        self.tls = None
        self.tls_in = None
        self.tls_out = None
        self.buffer = b""
        self.packet_size = 4096
        self.bulk_table = None

    # The transport: plain, or through a TLS session whose records go right into the socket.

    def read_exactly(self, size):
        while len(self.buffer) < size:
            if self.tls:
                try:
                    self.buffer += self.tls.read(65536)
                    continue
                except ssl.SSLWantReadError:
                    pass
            data = self.sock.recv(65536)
            if not data:
                raise ConnectionClosed()
            if self.tls:
                self.tls_in.write(data)
            else:
                self.buffer += data
        res = self.buffer[:size]
        self.buffer = self.buffer[size:]
        return res

    def write(self, data):
        if self.tls:
            self.tls.write(data)
            data = self.tls_out.read()
        self.sock.sendall(data)

    def read_packet(self):
        header = self.read_exactly(8)
        packet_type, status, size = struct.unpack(">BBH", header[:4])
        return packet_type, status, self.read_exactly(size - 8)

    def read_message(self):
        packet_type, status, payload = self.read_packet()
        while not status & STATUS_END_OF_MESSAGE:
            _, status, more = self.read_packet()
            payload += more
        return packet_type, payload

    def send_message(self, packet_type, payload):
        chunk_size = self.packet_size - 8
        packets = bytearray()
        packet_id = 1
        pos = 0
        while True:
            chunk = payload[pos : pos + chunk_size]
            pos += chunk_size
            is_last = pos >= len(payload)
            packets += struct.pack(">BBHHBB", packet_type, STATUS_END_OF_MESSAGE if is_last else 0, len(chunk) + 8, 0, packet_id % 256, 0)
            packets += chunk
            packet_id += 1
            if is_last:
                break
        self.write(packets)

    # The stages of a connection.

    def pre_login(self):
        packet_type, payload = self.read_message()
        if packet_type != PACKET_PRELOGIN:
            raise ValueError("expected a pre-login, got the packet type 0x%02X" % packet_type)

        client_encryption = None
        pos = 0
        while payload[pos] != 0xFF:
            option, offset, length = struct.unpack(">BHH", payload[pos : pos + 5])
            if option == 1:
                client_encryption = payload[offset]
            pos += 5
        log("pre-login: the client asks for encryption %d" % client_encryption)

        encryption = {"on": ENCRYPT_ON, "off": ENCRYPT_OFF, "not_supported": ENCRYPT_NOT_SUPPORTED}[self.args.encryption]
        # The client that asks to encrypt everything gets it, if the server can encrypt at all.
        if client_encryption == ENCRYPT_ON and encryption == ENCRYPT_OFF:
            encryption = ENCRYPT_ON

        # The options: the version (6 bytes) and the encryption (1 byte).
        options = struct.pack(">BHH", 0, 11, 6) + struct.pack(">BHH", 1, 17, 1) + b"\xff"
        self.send_message(PACKET_RESPONSE, options + bytes([16, 0, 0x10, 0, 0, 0]) + bytes([encryption]))
        return encryption

    def tls_handshake(self):
        # The messages of the handshake travel inside packets of the type "pre-login".
        self.tls_in = ssl.MemoryBIO()
        self.tls_out = ssl.MemoryBIO()
        tls = self.tls_context.wrap_bio(self.tls_in, self.tls_out, server_side=True)
        while True:
            try:
                tls.do_handshake()
                break
            except ssl.SSLWantReadError:
                data = self.tls_out.read()
                if data:
                    self.send_message(PACKET_PRELOGIN, data)
                _, _, payload = self.read_packet()
                self.tls_in.write(payload)
        data = self.tls_out.read()
        if data:
            self.send_message(PACKET_PRELOGIN, data)
        self.tls = tls

    def login(self):
        packet_type, payload = self.read_message()
        if packet_type != PACKET_LOGIN:
            raise ValueError("expected a login, got the packet type 0x%02X" % packet_type)

        def field(index):
            offset, length = struct.unpack("<HH", payload[36 + index * 4 : 40 + index * 4])
            return payload[offset : offset + length * 2]

        user = field(1).decode("utf-16-le")
        password = bytes(((b ^ 0xA5) >> 4 | ((b ^ 0xA5) << 4) & 0xF0) for b in field(2)).decode("utf-16-le")
        database = field(8).decode("utf-16-le")
        tds_version, packet_size = struct.unpack("<II", payload[4:12])
        option_flags_2 = payload[25]
        log(
            "login: user %s, database %s, application %s, protocol 0x%08X, session options like ODBC: %s"
            % (user, database, field(3).decode("utf-16-le"), tds_version, "yes" if option_flags_2 & 0x02 else "no")
        )
        return user, password, database, packet_size

    def finish_login(self, user, password, database, requested_packet_size):
        if self.args.redirect_to:
            # The answer of the gateway of Azure SQL: go to another server.
            target = struct.pack("<BH", 0, self.args.redirect_to) + us_varchar(self.args.redirect_host)
            routing = struct.pack("<H", len(target)) + target + struct.pack("<H", 0)
            # Record the redirect before the client can query the destination.
            log("login: redirected to %s:%d" % (self.args.redirect_host, self.args.redirect_to))
            self.send_message(PACKET_RESPONSE, token_env_change(20, routing, b"") + token_done())
            return False

        if user != "tester" or password != self.args.password:
            self.send_message(PACKET_RESPONSE, token_error(18456, "Login failed for user '%s'." % user, 14) + token_done(0x02))
            log("login: failed")
            return False

        if database != "testdb":
            self.send_message(
                PACKET_RESPONSE,
                token_error(4060, 'Cannot open database "%s" requested by the login. The login failed.' % database, 11) + token_done(0x02),
            )
            log("login: unknown database")
            return False

        new_packet_size = self.args.packet_size or min(requested_packet_size, 32767)
        ack = bytes([1]) + bytes.fromhex("74000004") + b_varchar("Microsoft SQL Server") + bytes([16, 0, 0x10, 0])
        response = (
            token_env_change(1, b_varchar(database), b_varchar("master"))
            # The collation of the database.
            + token_env_change(7, bytes([5]) + COLLATION_CP1252, bytes([0]))
            + bytes([0xAD])
            + struct.pack("<H", len(ack))
            + ack
            + token_env_change(4, b_varchar(str(new_packet_size)), b_varchar("4096"))
            # The acknowledgement of the features: UTF-8 support.
            + bytes([0xAE, 0x0A])
            + struct.pack("<I", 1)
            + b"\x01\xff"
            + token_done()
        )
        self.send_message(PACKET_RESPONSE, response)
        self.packet_size = new_packet_size
        return True

    def batch(self, payload):
        headers_size = struct.unpack("<I", payload[:4])[0]
        query = payload[headers_size:].decode("utf-16-le")
        # A line of the log is a query: the line breaks of a query are written like in a string of Python.
        log("query: " + query.replace("\\", "\\\\").replace("\n", "\\n").replace("\r", "\\r"))

        match = re.fullmatch(r'INSERT BULK (?:"dbo"\.)?"(\w+)" \((.*)\) WITH \((.*)\)', query)
        if match:
            self.bulk_table = match.group(1)
            self.send_message(PACKET_RESPONSE, token_done())
            return

        match = re.fullmatch(r"DECLARE @tsql nvarchar\(max\) = (.*);\nEXEC sp_describe_first_result_set @tsql = @tsql;", query, re.DOTALL)
        if match:
            self.describe_user_query(parse_string_expression(match.group(1)))
            return

        match = re.fullmatch(r'SELECT (TOP \((\d+)\) |TOP 0 )?(.*?) FROM (?:"dbo"\.)?"(\w+)"( WHERE .*)?', query, re.DOTALL)
        if not match:
            self.user_query(query)
            return

        table_name = match.group(4)
        table = TABLES.get(table_name)
        if table is None and table_name in LAZY_TABLES:
            table = LAZY_TABLES[table_name]()
        if table is None:
            self.send_message(PACKET_RESPONSE, token_error(208, "Invalid object name '%s'." % table_name, 16) + token_done(0x02))
            return

        if table_name == "hostile_packet":
            self.write(struct.pack(">BBHHBB", PACKET_RESPONSE, STATUS_END_OF_MESSAGE, 4, 0, 1, 0))
            return

        # The structure of a table is answered properly, if it has one.
        if table.raw_response is not None and (not table.columns or match.group(1) != "TOP 0 "):
            self.send_message(PACKET_RESPONSE, table.raw_response)
            return

        if match.group(3) == "*":
            positions = list(range(len(table.columns)))
        else:
            names = [name for name, _, _ in table.columns]
            requested = re.findall(r'"(\w+)"', match.group(3))
            unknown = [name for name in requested if name not in names]
            if unknown:
                self.send_message(PACKET_RESPONSE, token_error(207, "Invalid column name '%s'." % unknown[0], 16) + token_done(0x02))
                return
            positions = [names.index(name) for name in requested]

        columns = [table.columns[i] for i in positions]
        rows = [] if match.group(1) == "TOP 0 " else table.rows
        if match.group(2):
            rows = rows[: int(match.group(2))]

        response = token_metadata(columns)
        for number, row in enumerate(rows):
            if table.error_after_rows is not None and number == table.error_after_rows:
                response += token_error(8134, "Divide by zero error encountered.", 16) + token_done(0x02)
                self.send_message(PACKET_RESPONSE, response)
                return
            response += token_row(columns, [row[i] for i in positions])
        response += token_done(0x10, len(rows))
        self.send_message(PACKET_RESPONSE, response)

    def describe_user_query(self, query):
        log("describe: " + query.replace("\\", "\\\\").replace("\n", "\\n").replace("\r", "\\r"))
        try:
            columns, _, _ = resolve_user_query(query)
        except QueryError as e:
            self.send_message(PACKET_RESPONSE, token_error(e.number, e.message, 16) + token_done(0x02))
            return

        # A batch that returns no result set is described with a result set that has no rows.
        response = token_metadata(DESCRIPTION_COLUMNS)
        for number, column in enumerate(columns):
            response += token_row(DESCRIPTION_COLUMNS, describe_column(number + 1, column))
        self.send_message(PACKET_RESPONSE, response + tokens_end_of_procedure(len(columns)))

    def user_query(self, query):
        try:
            columns, rows, is_procedure = resolve_user_query(query)
        except QueryError as e:
            self.send_message(PACKET_RESPONSE, token_error(e.number, e.message, 16) + token_done(0x02))
            return

        if not columns:
            self.send_message(PACKET_RESPONSE, token_done())
            return

        response = bytearray(token_metadata(columns))
        for row in rows:
            response += token_row(columns, row)
        response += tokens_end_of_procedure(len(rows)) if is_procedure else token_done(0x10, len(rows))
        self.send_message(PACKET_RESPONSE, bytes(response))

    def bulk_load(self, payload):
        try:
            num_rows = log_bulk_load(payload)
        except ValueError as e:
            log("bulk load: " + str(e))
            self.send_message(PACKET_RESPONSE, token_error(4804, "Invalid bulk load: %s." % e, 16) + token_done(0x02))
            return
        log("bulk load into %s: %d rows" % (self.bulk_table, num_rows))
        self.send_message(PACKET_RESPONSE, token_done(0x10, num_rows))

    def run(self):
        encryption = self.pre_login()
        if encryption == ENCRYPT_NOT_SUPPORTED:
            return

        self.tls_handshake()
        login = self.login()
        if encryption == ENCRYPT_OFF:
            # Only the login was encrypted.
            self.tls = None

        if not self.finish_login(*login):
            return

        while True:
            packet_type, payload = self.read_message()
            if packet_type == PACKET_SQL_BATCH:
                self.batch(payload)
            elif packet_type == PACKET_BULK_LOAD:
                self.bulk_load(payload)
            else:
                raise ValueError("unexpected packet type 0x%02X" % packet_type)


def serve(sock, args, tls_context):
    try:
        if args.silent:
            log("connection: accepted, no answer")
            while sock.recv(65536):
                pass
            return
        Session(sock, args, tls_context).run()
    except ConnectionClosed:
        pass
    except (ValueError, ssl.SSLError, OSError, struct.error, IndexError) as e:
        log("error: %s: %s" % (type(e).__name__, e))
    finally:
        sock.close()


def main():
    global log_fd

    parser = argparse.ArgumentParser()
    parser.add_argument("--dir", required=True)
    parser.add_argument("--cert", required=True)
    parser.add_argument("--key", required=True)
    parser.add_argument("--encryption", choices=["on", "off", "not_supported"], default="off")
    parser.add_argument("--packet-size", type=int, default=0)
    parser.add_argument("--password", default="Pass word 😀")
    parser.add_argument("--redirect-to", type=int, default=0)
    parser.add_argument("--redirect-host", default="127.0.0.1")
    # Takes a port and does not listen on it: connecting is refused, and nobody else gets the port meanwhile.
    parser.add_argument("--bind-only", action="store_true")
    # Accepts connections and never answers.
    parser.add_argument("--silent", action="store_true")
    args = parser.parse_args()

    log_fd = os.open(os.path.join(args.dir, "log"), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    add_hostile_tables()

    tls_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls_context.load_cert_chain(args.cert, args.key)

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    if not args.bind_only:
        listener.listen(64)

    with open(os.path.join(args.dir, "port.tmp"), "w") as f:
        f.write(str(listener.getsockname()[1]))
    os.rename(os.path.join(args.dir, "port.tmp"), os.path.join(args.dir, "port"))

    if args.bind_only:
        threading.Event().wait()

    while True:
        sock, _ = listener.accept()
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        threading.Thread(target=serve, args=(sock, args, tls_context), daemon=True).start()


if __name__ == "__main__":
    main()
