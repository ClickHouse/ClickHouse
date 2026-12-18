#!/usr/bin/env python3
"""A minimal native-protocol peer for `ssh_key` authentication, over plain TCP.

It can play a client that signs either message layout and answers with either response packet,
or a server that checks what the client signs for a given challenge. Signatures are made and checked with
`ssh-keygen -Y`, in the same SSHSIG format (namespace `clickhouse`, SHA-256) as the server.

Client:
    ssh_key_auth_peer.py client <host> <port> <user> <private key file> <layout> <response> [<signed host> [<sent host>]]

    Sends `Hello`, requests a challenge, and signs the <layout> message: `legacy`, `host` (with <signed host> in it),
    `legacy-without-suffix` (the legacy message over the challenge without the host binding suffix, as a client signs it
    after a relay has removed the suffix), or `garbage` (no valid signature). Answers with `SSHChallengeResponse` if
    <response> is `legacy`, or with `SSHChallengeResponseWithHost` and <sent host> (by default, <signed host>) if it is `host`.
    Prints whether the challenge has the suffix, then `authenticated` or the exception the server has sent.

Server:
    ssh_key_auth_peer.py server <port file> <challenge>

    Accepts one connection and sends the <challenge>: `random` (32 random bytes, as an old server does) or `shifted`
    (bytes in front of a challenge with the suffix, as a relay that moves bytes of `Hello` into the challenge would send).
    Prints which message the client has signed and whether the signature is valid for it, built from the client's `Hello`.
    Then fails the authentication.
"""

import os
import secrets
import socket
import subprocess
import sys
import tempfile

SSH_KEY_AUTHENTICATION_MARKER = " SSH KEY AUTHENTICATION "
MESSAGE_TAG = "ClickHouse native ssh_key auth v1"
CHALLENGE_SUFFIX = b"ClickHouse native ssh_key auth with host"
REVISION = 54499

CLIENT_HELLO = 0
CLIENT_SSH_CHALLENGE_REQUEST = 11
CLIENT_SSH_CHALLENGE_RESPONSE = 12
CLIENT_SSH_CHALLENGE_RESPONSE_WITH_HOST = 15
SERVER_HELLO = 0
SERVER_EXCEPTION = 2
SERVER_SSH_CHALLENGE = 18


def var_uint(value):
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def string(value):
    if isinstance(value, str):
        value = value.encode()
    return var_uint(len(value)) + value


class Reader:
    def __init__(self, sock):
        self.sock = sock

    def exactly(self, size):
        data = b""
        while len(data) < size:
            chunk = self.sock.recv(size - len(data))
            if not chunk:
                raise EOFError("connection closed")
            data += chunk
        return data

    def var_uint(self):
        result = 0
        shift = 0
        while True:
            byte = self.exactly(1)[0]
            result |= (byte & 0x7F) << shift
            if not byte & 0x80:
                return result
            shift += 7

    def string(self):
        return self.exactly(self.var_uint())


def print_exception(reader, user):
    code = int.from_bytes(reader.exactly(4), "little", signed=True)
    reader.string()  # name
    message = reader.string().decode().removeprefix("DB::Exception: ").replace(user, "<user>")
    print("exception", {516: "AUTHENTICATION_FAILED"}.get(code, str(code)) + ":", message)


def legacy_message(revision, database, user, challenge, host=None):
    return str(revision).encode() + database + user + challenge


def host_message(revision, database, user, challenge, host):
    fields = [MESSAGE_TAG.encode(), str(revision).encode(), database, user, challenge, host.encode()]
    return b"".join(string(field) for field in fields)


def sign(key_file, message):
    result = subprocess.run(
        ["ssh-keygen", "-Y", "sign", "-n", "clickhouse", "-O", "hashalg=sha256", "-f", key_file],
        input=message,
        capture_output=True,
        check=True,
    )
    return result.stdout


def signature_is_valid(signature, message):
    with tempfile.NamedTemporaryFile(suffix=".sig") as signature_file:
        signature_file.write(signature)
        signature_file.flush()
        result = subprocess.run(
            ["ssh-keygen", "-Y", "check-novalidate", "-n", "clickhouse", "-s", signature_file.name],
            input=message,
            capture_output=True,
        )
    return result.returncode == 0


def run_client(host, port, user, key_file, layout, response, signed_host, sent_host):
    sock = socket.create_connection((host, port), timeout=60)
    reader = Reader(sock)
    database = b""
    sock.sendall(
        var_uint(CLIENT_HELLO)
        + string("ssh_key_auth_peer")
        + var_uint(26)
        + var_uint(1)
        + var_uint(REVISION)
        + string(database)
        + string(SSH_KEY_AUTHENTICATION_MARKER + user)
        + string("")
        + var_uint(CLIENT_SSH_CHALLENGE_REQUEST)
    )

    packet = reader.var_uint()
    if packet == SERVER_EXCEPTION:
        print_exception(reader, user)
        return
    assert packet == SERVER_SSH_CHALLENGE, packet
    challenge = reader.string()
    print("received a challenge", "with" if challenge.endswith(CHALLENGE_SUFFIX) else "without", "the suffix")

    if layout == "garbage":
        signature = b"garbage"
    elif layout == "legacy-without-suffix":
        signature = sign(key_file, legacy_message(REVISION, database, user.encode(), challenge.removesuffix(CHALLENGE_SUFFIX)))
    else:
        build = legacy_message if layout == "legacy" else host_message
        signature = sign(key_file, build(REVISION, database, user.encode(), challenge, signed_host))

    if response == "legacy":
        sock.sendall(var_uint(CLIENT_SSH_CHALLENGE_RESPONSE) + string(signature))
    else:
        sock.sendall(var_uint(CLIENT_SSH_CHALLENGE_RESPONSE_WITH_HOST) + string(signature) + string(sent_host))

    packet = reader.var_uint()
    if packet == SERVER_HELLO:
        print("authenticated")
    elif packet == SERVER_EXCEPTION:
        print_exception(reader, user)
    else:
        print("unexpected packet", packet)


def run_server(port_file, challenge_kind):
    listener = socket.socket()
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(60)
    with open(port_file + ".tmp", "w") as f:
        f.write(str(listener.getsockname()[1]))
    os.rename(port_file + ".tmp", port_file)

    sock, _ = listener.accept()
    listener.close()
    sock.settimeout(60)
    reader = Reader(sock)

    assert reader.var_uint() == CLIENT_HELLO
    reader.string()  # client name
    reader.var_uint()  # major
    reader.var_uint()  # minor
    revision = reader.var_uint()
    database = reader.string()
    user = reader.string()
    reader.string()  # password
    assert user.startswith(SSH_KEY_AUTHENTICATION_MARKER.encode())
    user = user[len(SSH_KEY_AUTHENTICATION_MARKER) :]
    assert reader.var_uint() == CLIENT_SSH_CHALLENGE_REQUEST

    challenge = secrets.token_bytes(32)
    if challenge_kind == "shifted":
        challenge = user + challenge + CHALLENGE_SUFFIX
    sock.sendall(var_uint(SERVER_SSH_CHALLENGE) + string(challenge))
    packet = reader.var_uint()
    signature = reader.string()
    if packet == CLIENT_SSH_CHALLENGE_RESPONSE:
        signed = "the legacy message"
        message = legacy_message(revision, database, user, challenge)
    else:
        assert packet == CLIENT_SSH_CHALLENGE_RESPONSE_WITH_HOST, packet
        host = reader.string().decode()
        signed = f"the message with the host name '{host}'"
        message = host_message(revision, database, user, challenge, host)
    print("the client has signed", signed + ":", "valid" if signature_is_valid(signature, message) else "NOT valid")

    # Let the client finish with an error instead of a half-done handshake.
    code_authentication_failed = 516
    sock.sendall(
        var_uint(SERVER_EXCEPTION)
        + code_authentication_failed.to_bytes(4, "little")
        + string("DB::Exception")
        + string("old server test peer: done")
        + string("")
        + b"\x00"
    )
    sock.close()


if __name__ == "__main__":
    if sys.argv[1] == "client":
        host, port, user, key_file, layout, response = sys.argv[2:8]
        signed_host = sys.argv[8] if len(sys.argv) > 8 else "localhost"
        sent_host = sys.argv[9] if len(sys.argv) > 9 else signed_host
        run_client(host, int(port), user, key_file, layout, response, signed_host, sent_host)
    elif sys.argv[1] == "server":
        run_server(sys.argv[2], sys.argv[3])
    else:
        sys.exit(f"unknown mode {sys.argv[1]}")
