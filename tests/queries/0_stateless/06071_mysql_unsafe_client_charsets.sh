#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The MySQL interface refuses a character set of the client in which a byte below 0x80 can be a part of
# a multibyte character, in the handshake and in `SET NAMES` / `SET @@character_set_client`. The server
# reads the text of queries as bytes, so for a client in `gbk` the second byte 0x5C of a character is
# a backslash, and a quote that the client escapes as `\'` ends the string literal.

USER="user_06071_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${USER}"
${CLICKHOUSE_CLIENT} --query "CREATE USER ${USER} IDENTIFIED WITH no_password"

python3 - "${USER}" <<'EOF'
import os
import socket
import struct
import sys
import time

HOST = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
PORT = int(os.environ.get("CLICKHOUSE_PORT_MYSQL", 9004))
USER = sys.argv[1]

CLIENT_PROTOCOL_41 = 0x00000200
CLIENT_SECURE_CONNECTION = 0x00008000
CLIENT_PLUGIN_AUTH = 0x00080000
COM_QUERY = 0x03


def recv_exact(sock, n):
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise ConnectionError("Connection closed by server")
        data += chunk
    return data


def read_packet(sock):
    header = recv_exact(sock, 4)
    return recv_exact(sock, header[0] | (header[1] << 8) | (header[2] << 16))


def send_packet(sock, sequence_id, payload):
    sock.sendall(struct.pack("<I", len(payload))[:3] + bytes([sequence_id]) + payload)


def describe(packet):
    if packet[0] == 0xFF:
        return f"ERR {struct.unpack('<H', packet[1:3])[0]}"
    if packet[0] == 0x00:
        return "OK"
    return f"packet 0x{packet[0]:02x}"


def login(collation_id):
    """Log in with an empty password and the collation in the handshake, return the socket and the reply."""
    sock = socket.create_connection((HOST, PORT), timeout=30)
    read_packet(sock)
    payload = struct.pack("<I", CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH)
    payload += struct.pack("<I", 0xFFFFFF)  # max_packet_size
    payload += bytes([collation_id])
    payload += b"\x00" * 23  # reserved
    payload += USER.encode() + b"\x00"
    payload += b"\x00"  # empty auth_response
    payload += b"mysql_native_password\x00"
    send_packet(sock, 1, payload)
    return sock, read_packet(sock)


def query(sock, text):
    """Send `COM_QUERY`, return the first reply packet and the values of the first column of the result set."""
    send_packet(sock, 0, bytes([COM_QUERY]) + text)
    first = read_packet(sock)
    if first[0] in (0x00, 0xFF):
        return first, []
    values = []
    eof_packets = 0
    while eof_packets < 2:
        packet = read_packet(sock)
        if packet[0] == 0xFE and len(packet) < 9:
            eof_packets += 1
        elif eof_packets == 1:
            values.append(packet[1 : 1 + packet[0]].decode())
    return first, values


# The query that a client in GBK builds from the value `縗' UNION ALL SELECT 'injected' -- `:
# it escapes the quote, and `縗` is `BF 5C` in GBK.
GBK_INJECTION = b"SELECT 'x' WHERE 'a' = '\xbf\x5c\x5c' UNION ALL SELECT 'injected' -- '"

print("-- handshake")
for name, collation_id in [
    ("utf8mb4_general_ci", 45),
    ("utf8mb4_0900_ai_ci", 255),
    ("utf8mb3_general_ci", 33),
    ("latin1_swedish_ci", 8),
    ("cp1251_general_ci", 51),
    ("euckr_korean_ci", 19),
    ("binary", 63),
    ("big5_chinese_ci", 1),
    ("sjis_japanese_ci", 13),
    ("gbk_chinese_ci", 28),
    ("cp932_japanese_ci", 95),
    ("gb18030_chinese_ci", 248),
    ("ucs2_general_ci", 35),
    ("utf16_general_ci", 54),
    ("utf16le_general_ci", 56),
    ("utf32_general_ci", 60),
    ("unassigned id 0", 0),
    ("unassigned id 17", 17),
]:
    sock, reply = login(collation_id)
    try:
        result = [describe(reply)]
        if reply[0] == 0xFF:
            # The server closes the connection, so the query does not run.
            try:
                packet, values = query(sock, GBK_INJECTION)
                result.append(f"{describe(packet)} {values}")
            except OSError:
                result.append("connection closed")
        print(f"{name}: {', '.join(result)}")
    finally:
        sock.close()

print("-- SET statements after a handshake in utf8mb4")
sock, reply = login(45)
try:
    print(f"login: {describe(reply)}")
    for statement in [
        "SET NAMES utf8mb4",
        "SET NAMES 'utf8mb4' COLLATE 'utf8mb4_general_ci'",
        "SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;",
        "SET NAMES utf8",
        "set names latin1",
        "SET NAMES binary",
        "SET NAMES=default",
        "SET @@character_set_client = utf8mb4",
        "SET @@session.character_set_client = 'latin1'",
        "SET character_set_results = gbk",
        "SET NAMES gbk",
        "SET NAMES 'big5' COLLATE 'big5_bin'",
        "SET NAMES `sjis`;",
        "SET NAMES cp932",
        "SET NAMES GB18030",
        "SET NAMES utf16",
        "SET NAMES no_such_charset",
        "SET @@character_set_client = gbk",
        "SET @@SESSION.character_set_client = 'big5'",
        "SET NAMES utf8mb4, @@character_set_client = gbk",
        "SET @@autocommit = 1, @@character_set_client = sjis",
        "SET NAMESgbk",
        "SET @@autocommit = 1, NAMES gbk",
        "SET autocommit = 1, CHARACTER SET big5",
        "SET @@autocommit = 1, CHARSET sjis",
        "SET autocommit = 1, sql_mode = ''",
        "SET @@autocommit = 1, NAMES utf8mb4",
        # Laravel, Rails, and MariaDB Connector/J setup statements.
        "SET NAMES 'utf8mb4' COLLATE 'utf8mb4_unicode_ci', SESSION sql_mode='ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES';",
        "SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci, @@SESSION.sql_mode = CONCAT(CONCAT(@@sql_mode, ',TRADITIONAL'), ',NO_AUTO_VALUE_ON_ZERO'), @@SESSION.wait_timeout = 2147483",
        "SET autocommit=1, sql_mode=CONCAT(@@sql_mode, ',STRICT_TRANS_TABLES'), NAMES utf8mb4 COLLATE utf8mb4_unicode_ci",
        "SET SESSION wait_timeout = 2147483, NAMES utf8mb4",
        "SET CHARACTER SET latin1, @@LOCAL.character_set_client = utf8mb4",
        "SET @@autocommit = 1, CHARSET utf8mb4",
        "SET NAMES gbk, SESSION sql_mode = ''",
        "SET NAMES utf8mb4, max_threads = 2",
        "SET NAMES utf8mb4 COLLATE, sql_mode = ''",
        "SET NAMES utf8mb4, @@SESSION.wait_timeout =",
        "SET NAMES utf8mb4,",
        "SET NAMES utf8mb4, sql_mode = CONCAT(@@sql_mode,",
        "SET @@lc_time_names = 'en_US'",
        "SET autocommit = 1; ",
        "SET @@autocommit = 1; SET NAMES gbk",
        "SET autocommit = 1; SET NAMES gbk",
        "SET NAMES utf8mb4; SELECT 1",
        # MySQL reads `/**/` and a vertical tab as a space, and runs the text of `/*! ... */`.
        "SET @@autocommit = 1, CHARACTER/**/SET gbk",
        "SET @@autocommit = 1, CHARACTER\x0bSET gbk",
        "SET @@autocommit = 1 /*!40101 , NAMES gbk */",
        "SET @@autocommit = 1 -- , NAMES gbk",
        "SET @@autocommit = 1 # , NAMES gbk",
        "SET NAMES utf8mb4 /* comment */",
        "SET autocommit = 1 /* comment */",
    ]:
        packet, _ = query(sock, statement.encode())
        print(f"{statement.encode('unicode_escape').decode()}: {describe(packet)}")
    packet, values = query(sock, b"SELECT 1")
    print(f"SELECT 1: {values}")
finally:
    sock.close()

print("-- a SET statement whose packet arrives in two parts")
sock, reply = login(45)
try:
    payload = bytes([COM_QUERY]) + b"SET NAMES utf8mb4, @@character_set_client = gbk"
    head = len(bytes([COM_QUERY]) + b"SET NAMES utf8mb4")
    sock.sendall(struct.pack("<I", len(payload))[:3] + b"\x00" + payload[:head])
    # Let the server read the first part alone: the statement must be checked as a whole all the same.
    time.sleep(0.2)
    sock.sendall(payload[head:])
    print(f"split statement: {describe(read_packet(sock))}")
    packet, values = query(sock, b"SELECT 1")
    print(f"SELECT 1: {values}")
finally:
    sock.close()

print("-- a SET statement longer than max_query_size")
sock, reply = login(45)
try:
    # The server refuses the statement without reading all of it, and closes the connection. The client can see
    # an error packet before the end of the connection or not (the unread data resets the connection), so both
    # outcomes give the same line.
    result = "connection closed"
    try:
        send_packet(sock, 0, bytes([COM_QUERY]) + b"SET @@autocommit = '" + b"a" * (4 << 20) + b"'")
        packet = read_packet(sock)
        if packet[0] != 0xFF:
            result = describe(packet)
        else:
            packet = read_packet(sock)
            result = f"error, then {describe(packet)}"
    except OSError:
        pass
    print(f"long statement: {result}")
finally:
    sock.close()
EOF

${CLICKHOUSE_CLIENT} --query "DROP USER ${USER}"
