#!/usr/bin/env python3
"""A fake MySQL server for the tests of the MySQL client of ClickHouse.

It answers the handshake, pings and queries of the client with replies which a real server sends
rarely or never: a switch of the authentication method, an error or a disconnect in the middle of
a result, several results for one query, the compressed protocol with pieces of every kind,
a request for a local file, packets which lie about their contents.

The name of the user the client connects as selects the scenario.

Usage: fake_mysql_server.py <port file>
The server listens on three free ports of 127.0.0.1 and on a Unix socket in the abstract namespace,
and writes to the port file, separated by spaces:
  - the port of the server proper;
  - the port of a server which does not take the database in the handshake;
  - the port of a server which starts with a packet of the maximum size;
  - the name of the Unix socket of the server proper.
"""

import hashlib
import socket
import struct
import sys
import threading
import zlib

CLIENT_LONG_FLAG = 1 << 2
CLIENT_CONNECT_WITH_DB = 1 << 3
CLIENT_COMPRESS = 1 << 5
CLIENT_PROTOCOL_41 = 1 << 9
CLIENT_TRANSACTIONS = 1 << 13
CLIENT_SECURE_CONNECTION = 1 << 15
CLIENT_MULTI_RESULTS = 1 << 17
CLIENT_PLUGIN_AUTH = 1 << 19
CLIENT_CONNECT_ATTRS = 1 << 20
CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA = 1 << 21

SERVER_CAPABILITIES = (
    CLIENT_LONG_FLAG
    | CLIENT_CONNECT_WITH_DB
    | CLIENT_COMPRESS
    | CLIENT_PROTOCOL_41
    | CLIENT_TRANSACTIONS
    | CLIENT_SECURE_CONNECTION
    | CLIENT_MULTI_RESULTS
    | CLIENT_PLUGIN_AUTH
    | CLIENT_CONNECT_ATTRS
    | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
)

SERVER_STATUS_IN_TRANS = 0x0001
SERVER_STATUS_AUTOCOMMIT = 0x0002
SERVER_MORE_RESULTS_EXISTS = 0x0008

MAX_PACKET = 0xFFFFFF

SCRAMBLE = b"abcdefghijklmnopqrst"
NEW_SCRAMBLE = b"01234567890123456789"
PASSWORD = b"secret"

TYPE_VAR_STRING = 253


def lenenc_int(value):
    if value < 0xFB:
        return bytes([value])
    if value <= 0xFFFF:
        return b"\xfc" + struct.pack("<H", value)
    if value <= 0xFFFFFF:
        return b"\xfd" + struct.pack("<I", value)[:3]
    return b"\xfe" + struct.pack("<Q", value)


def lenenc_str(value):
    return lenenc_int(len(value)) + value


def native_password_scramble(password, scramble):
    stage1 = hashlib.sha1(password).digest()
    stage2 = hashlib.sha1(stage1).digest()
    mask = hashlib.sha1(scramble + stage2).digest()
    return bytes(a ^ b for a, b in zip(stage1, mask))


class Disconnected(Exception):
    pass


class Connection:
    def __init__(self, sock, connection_id):
        self.sock = sock
        self.connection_id = connection_id
        self.sequence = 0
        self.compressed = False
        self.compressed_sequence = 0
        # The stream of packets inside the compressed protocol.
        self.plain_input = b""
        # How the next pieces of the compressed protocol are sent: every kind in turn.
        self.piece_kind = 0
        self.queries = 0

    def recv_exact(self, size):
        data = b""
        while len(data) < size:
            chunk = self.sock.recv(size - len(data))
            if not chunk:
                raise Disconnected()
            data += chunk
        return data

    def read_plain(self, size):
        if not self.compressed:
            return self.recv_exact(size)
        while len(self.plain_input) < size:
            header = self.recv_exact(7)
            compressed_size = int.from_bytes(header[:3], "little")
            self.compressed_sequence = (header[3] + 1) & 0xFF
            uncompressed_size = int.from_bytes(header[4:7], "little")
            body = self.recv_exact(compressed_size)
            if uncompressed_size:
                body = zlib.decompress(body)
                assert len(body) == uncompressed_size
            self.plain_input += body
        data, self.plain_input = self.plain_input[:size], self.plain_input[size:]
        return data

    def read_packet(self):
        payload = b""
        while True:
            header = self.read_plain(4)
            size = int.from_bytes(header[:3], "little")
            self.sequence = (header[3] + 1) & 0xFF
            payload += self.read_plain(size)
            if size < MAX_PACKET:
                return payload

    def frame(self, payload):
        """The packets of a payload, split at the maximum size of a packet."""
        data = b""
        pos = 0
        while True:
            part = payload[pos : pos + MAX_PACKET]
            data += struct.pack("<I", len(part))[:3] + bytes([self.sequence]) + part
            self.sequence = (self.sequence + 1) & 0xFF
            pos += len(part)
            if len(part) < MAX_PACKET:
                return data

    def send_raw(self, data):
        """Sends a part of the stream of packets, wrapping it into the compressed protocol if it is on."""
        if not self.compressed:
            self.sock.sendall(data)
            return

        # Pieces of different kinds, cut at places which have nothing to do with the bounds of the packets:
        # a compressed one, one which is too short to be compressed, an uncompressed long one.
        pos = 0
        while pos < len(data):
            kind = self.piece_kind % 3
            self.piece_kind += 1
            size = [1000, 3, 100][kind]
            piece = data[pos : pos + size]
            pos += len(piece)
            if kind == 0:
                body = zlib.compress(piece)
                uncompressed_size = len(piece)
            else:
                body = piece
                uncompressed_size = 0
            header = (
                struct.pack("<I", len(body))[:3]
                + bytes([self.compressed_sequence])
                + struct.pack("<I", uncompressed_size)[:3]
            )
            self.compressed_sequence = (self.compressed_sequence + 1) & 0xFF
            self.sock.sendall(header + body)

    def send(self, payload):
        self.send_raw(self.frame(payload))

    def ok(self, status=SERVER_STATUS_AUTOCOMMIT):
        self.send(b"\x00\x00\x00" + struct.pack("<H", status) + b"\x00\x00")

    def error(self, code, message):
        self.send(b"\xff" + struct.pack("<H", code) + b"#HY000" + message)

    def end_of_data(self, status=SERVER_STATUS_AUTOCOMMIT):
        self.send(b"\xfe\x00\x00" + struct.pack("<H", status))

    def result_header(self, names):
        self.send(lenenc_int(len(names)))
        for name in names:
            self.send(
                lenenc_str(b"def")
                + lenenc_str(b"db")
                + lenenc_str(b"t")
                + lenenc_str(b"t")
                + lenenc_str(name)
                + lenenc_str(name)
                + b"\x0c"
                + struct.pack("<HIBHB", 45, 255, TYPE_VAR_STRING, 0, 0)
                + b"\x00\x00"
            )
        self.end_of_data()

    def row(self, values):
        self.send(b"".join(b"\xfb" if value is None else lenenc_str(value) for value in values))

    def result(self, names, rows, status=SERVER_STATUS_AUTOCOMMIT):
        self.result_header(names)
        for values in rows:
            self.row(values)
        self.end_of_data(status)


log_lock = threading.Lock()


def log(message):
    # The connections are served by threads: a line is written as a whole, or two of them get mixed.
    with log_lock:
        sys.stdout.write(message + "\n")
        sys.stdout.flush()


def handle_query(connection, scenario, query):
    connection.queries += 1
    this_connection = str(connection.queries).encode()

    if scenario == "rows":
        connection.result([b"s"], [[b"first"], [None], [b""], [b"last"]])
    elif scenario == "reuse":
        # Shows that the queries come over the same connection.
        connection.result([b"s"], [[b"query " + this_connection + b" of the connection"]])
    elif scenario == "dictionary":
        connection.result([b"id", b"s"], [[b"1", b"one"], [b"2", b"two"]])
    elif scenario == "transaction_lost":
        # The connection is closed right after the transaction is started. The statements of the transaction
        # must not come over another connection: there they would be committed one by one.
        if query.startswith("START TRANSACTION"):
            connection.ok(SERVER_STATUS_AUTOCOMMIT | SERVER_STATUS_IN_TRANS)
            raise Disconnected()
        if query.startswith("INSERT"):
            log("transaction_lost: INSERT outside of the transaction")
        connection.ok()
    elif scenario == "close_after_query":
        connection.result([b"s"], [[b"query " + this_connection + b" of the connection"]])
        raise Disconnected()
    elif scenario == "multi_result":
        # Two results for one query: the client reads the first one and has to get past the second one.
        connection.result([b"s"], [[b"first result, query " + this_connection]], SERVER_STATUS_AUTOCOMMIT | SERVER_MORE_RESULTS_EXISTS)
        connection.result([b"a", b"b"], [[b"second", b"result"]], SERVER_STATUS_AUTOCOMMIT | SERVER_MORE_RESULTS_EXISTS)
        connection.ok()
    elif scenario == "error_in_result":
        connection.result_header([b"s"])
        connection.row([b"a row before the error"])
        connection.error(1317, b"Query execution was interrupted")
    elif scenario == "disconnect_in_result":
        connection.result_header([b"s"])
        connection.row([b"a row before the disconnect"])
        raise Disconnected()
    elif scenario == "local_infile":
        # A request for the contents of a file of the client.
        connection.send(b"\xfb/etc/passwd")
        try:
            data = connection.sock.recv(65536)
        except OSError:
            data = b""
        log("local_infile: the client has " + ("sent %d bytes" % len(data) if data else "closed the connection"))
        raise Disconnected()
    elif scenario == "truncated_row":
        # The value says that it is longer than its packet.
        connection.result_header([b"s"])
        connection.send(b"\xfc\xff\xff" + b"abc")
        connection.end_of_data()
    elif scenario == "missing_value":
        # A row with fewer values than there are columns.
        connection.result_header([b"s", b"t"])
        connection.send(lenenc_str(b"only one"))
        connection.end_of_data()
    elif scenario == "too_many_columns":
        connection.send(lenenc_int(1 << 40))
    elif scenario == "empty_packet":
        connection.send(b"")
    elif scenario == "long_value":
        # A value which does not fit into one packet, so that its row is split.
        connection.result([b"s"], [[b"x" * 20000000], [b"after"]])
    elif scenario == "boundary":
        # A row whose packet is exactly of the maximum size is followed by an empty packet.
        value = b"y" * (MAX_PACKET - 4)
        assert len(lenenc_str(value)) == MAX_PACKET
        connection.result([b"s"], [[value], [b"after"]])
    else:
        connection.error(1105, b"Unknown scenario " + scenario.encode())


def wait_for_disconnect(sock):
    try:
        while sock.recv(65536):
            pass
    except OSError:
        pass


def serve(sock, connection_id, mode):
    connection = Connection(sock, connection_id)
    server_capabilities = SERVER_CAPABILITIES
    if mode == "without_db":
        server_capabilities &= ~CLIENT_CONNECT_WITH_DB
    try:
        if mode == "oversized_greeting":
            # The header of a packet of the maximum size, and nothing after it:
            # a client which waits for the payload instead of refusing it hangs.
            sock.sendall(b"\xff\xff\xff\x00")
            wait_for_disconnect(sock)
            return

        connection.send(
            b"\x0a"
            + b"8.0.0-fake\x00"
            + struct.pack("<I", connection_id)
            + SCRAMBLE[:8]
            + b"\x00"
            + struct.pack("<H", server_capabilities & 0xFFFF)
            + bytes([45])
            + struct.pack("<H", SERVER_STATUS_AUTOCOMMIT)
            + struct.pack("<H", server_capabilities >> 16)
            + bytes([len(SCRAMBLE) + 1])
            + b"\x00" * 10
            + SCRAMBLE[8:]
            + b"\x00"
            + b"mysql_native_password\x00"
        )

        response = connection.read_packet()
        capabilities = struct.unpack("<I", response[:4])[0]
        user_end = response.index(b"\x00", 32)
        scenario = response[32:user_end].decode()
        # The length of the answer to the scramble and the answer itself.
        answer_size = response[user_end + 1]
        answer = response[user_end + 2 : user_end + 2 + answer_size]

        if scenario == "switch_to_unknown":
            connection.send(b"\xfedialog\x00" + NEW_SCRAMBLE + b"\x00")
            connection.read_packet()
            log("switch_to_unknown: the client has answered")
            return
        if scenario == "switch_to_clear_password":
            connection.send(b"\xfemysql_clear_password\x00")
            data = connection.read_packet()
            log("switch_to_clear_password: the client has sent %r" % data)
            return
        if scenario == "switch_to_native":
            # The client has answered the first scramble. Ask it to answer another one with the same method.
            connection.send(b"\xfemysql_native_password\x00" + NEW_SCRAMBLE + b"\x00")
            answer = connection.read_packet()
            if answer != native_password_scramble(PASSWORD, NEW_SCRAMBLE):
                connection.error(1045, b"Access denied: wrong answer to the second scramble")
                return
        elif scenario == "check_password":
            if answer != native_password_scramble(PASSWORD, SCRAMBLE):
                connection.error(1045, b"Access denied: wrong answer to the scramble")
                return
        elif scenario == "denied":
            connection.error(1045, b"Access denied for user 'denied'")
            return
        elif scenario == "disconnect_in_auth":
            return
        elif scenario == "oversized_auth":
            sock.sendall(b"\xff\xff\xff" + bytes([connection.sequence]))
            wait_for_disconnect(sock)
            return

        connection.ok()

        if scenario in ("check_password", "switch_to_native", "init_db"):
            scenario = "rows"

        if scenario == "compressed":
            if not capabilities & CLIENT_COMPRESS:
                log("compressed: the client has not asked for compression")
            connection.compressed = bool(capabilities & CLIENT_COMPRESS)
            scenario = "long_value"

        while True:
            connection.sequence = 0
            connection.compressed_sequence = 0
            packet = connection.read_packet()
            command = packet[0]
            if command == 0x01:  # Quit
                return
            if command == 0x0E:  # Ping
                connection.ok()
            elif command == 0x02:  # InitDB
                log("init_db: the client has selected the database %r" % packet[1:].decode())
                connection.ok()
            elif command == 0x03:  # Query
                query = packet[1:].decode()
                if query.startswith("SET NAMES") or query.startswith("SET sql_mode"):
                    connection.ok()
                elif query == "SELECT @@sql_mode":
                    # The check of the session which the client does on every connection.
                    connection.result([b"@@sql_mode"], [[b"STRICT_TRANS_TABLES"]])
                else:
                    handle_query(connection, scenario, query)
            else:
                connection.error(1047, b"Unknown command")
    except (Disconnected, OSError):
        pass
    finally:
        try:
            sock.close()
        except OSError:
            pass


def listen():
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(64)
    return listener


connection_ids = iter(range(1, 1 << 30))
connection_ids_lock = threading.Lock()


def accept(listener, mode):
    while True:
        sock, _ = listener.accept()
        if sock.family == socket.AF_INET:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        with connection_ids_lock:
            connection_id = next(connection_ids)
        threading.Thread(target=serve, args=(sock, connection_id, mode), daemon=True).start()


def main():
    port_file = sys.argv[1]

    listeners = [(listen(), mode) for mode in ("normal", "without_db", "oversized_greeting")]
    ports = [listener.getsockname()[1] for listener, _ in listeners]

    # A name in the abstract namespace of Linux: it starts with a zero byte, and there is no file to remove.
    socket_name = "fake_mysql_%d" % ports[0]
    local_listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    local_listener.bind("\0" + socket_name)
    local_listener.listen(64)
    listeners.append((local_listener, "normal"))

    with open(port_file, "w") as f:
        f.write("%d %d %d %s" % (ports[0], ports[1], ports[2], socket_name))

    for listener, mode in listeners[1:]:
        threading.Thread(target=accept, args=(listener, mode), daemon=True).start()
    accept(*listeners[0])


if __name__ == "__main__":
    main()
