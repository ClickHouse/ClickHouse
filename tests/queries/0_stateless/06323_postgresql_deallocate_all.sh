#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Requires postgresql-client

set -eu
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

PG_USER="postgresql_user_06323_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${PG_USER} HOST IP '127.0.0.1' IDENTIFIED WITH no_password"
trap '${CLICKHOUSE_CLIENT} -q "DROP USER ${PG_USER}"' EXIT

function run_psql()
{
    psql --host 127.0.0.1 --port "${CLICKHOUSE_PORT_POSTGRESQL}" "${CLICKHOUSE_DATABASE}" --user "${PG_USER}" \
        --no-psqlrc --tuples-only --no-align 2>&1
}

run_psql <<'SQL'
DEALLOCATE ALL;
PREPARE keep_me AS SELECT 42;
PREPARE "ALL" AS SELECT 1;
DEALLOCATE "ALL";
PREPARE other AS SELECT 2;
DEALLOCATE PREPARE other;
EXECUTE keep_me;
DEALLOCATE PREPARE ALL;
PREPARE keep_me AS SELECT 7;
EXECUTE keep_me;
DISCARD PLANS;
EXECUTE keep_me;
DEALLOCATE keep_me;
PREPARE prepare AS SELECT 8;
DEALLOCATE prepare;
PREPARE prepare AS SELECT 9;
EXECUTE prepare;
DEALLOCATE PREPARE prepare;
SQL

# An error can close the connection, so check each removed name in a fresh session.
for command in 'DEALLOCATE ALL' 'DEALLOCATE PREPARE aLl' 'DISCARD ALL'; do
    for name in s1 s2; do
        run_psql <<SQL | grep -o 'Unknown statement'
PREPARE s1 AS SELECT 1;
PREPARE s2 AS SELECT 2;
${command};
EXECUTE ${name};
SQL
    done
done

# The same commands through the extended query protocol.
PG_USER="$PG_USER" PG_DATABASE="$CLICKHOUSE_DATABASE" PG_PORT="$CLICKHOUSE_PORT_POSTGRESQL" python3 - <<'PYTHON'
import os
import socket
import struct

sock = socket.create_connection(("127.0.0.1", int(os.environ["PG_PORT"])), timeout=60)
stream = sock.makefile("rb")


def cstring(text):
    return text.encode() + b"\0"


def send(kind, body=b""):
    sock.sendall(kind + struct.pack(">i", 4 + len(body)) + body)


def until_ready():
    """Returns the values, the command tags and the errors up to `ReadyForQuery`."""
    result = []
    while True:
        kind = stream.read(1)
        body = stream.read(struct.unpack(">i", stream.read(4))[0] - 4)
        if kind == b"Z":
            return " | ".join(result)
        if kind == b"D":
            result.append(body[6:].decode())
        elif kind == b"C":
            result.append(body[:-1].decode())
        elif kind == b"E":
            result.append("Unknown statement" if b"Unknown statement" in body else body.decode())


def simple(query):
    send(b"Q", cstring(query))
    return until_ready()


def parse(name, query):
    send(b"P", cstring(name) + cstring(query) + struct.pack(">h", 0))


def execute(name):
    send(b"B", cstring("") + cstring(name) + struct.pack(">hhh", 0, 0, 0))
    send(b"E", cstring("") + struct.pack(">i", 0))


def sync():
    send(b"S")
    return until_ready()


startup = cstring("user") + cstring(os.environ["PG_USER"]) + cstring("database") + cstring(os.environ["PG_DATABASE"]) + b"\0"
sock.sendall(struct.pack(">ii", 8 + len(startup), 196608) + startup)
until_ready()

# `psql` can remove comments, so they are tested here, also through the simple query protocol.
for command in (
    "/* pool */ DISCARD ALL",
    "DISCARD /* pool */ ALL",
    "DISCARD ALL /* pool */;",
    "DISCARD ALL; /* pool */ ;",
    "DISCARD -- pool\nALL",
    "/* pool */ DEALLOCATE /* pool */ ALL",
):
    simple("PREPARE s AS SELECT 1")
    print(repr(command), "->", simple(command), "|", simple("EXECUTE s"))
    simple("PREPARE s AS SELECT 1")
    parse("", command)
    execute("")
    print("extended ->", sync(), "|", simple("EXECUTE s"))

for command in ("DEALLOCATE ALL", "DEALLOCATE PREPARE ALL", "DISCARD ALL", "DEALLOCATE s", "DEALLOCATE PREPARE s"):
    simple("PREPARE s AS SELECT 1")
    parse("", command)
    execute("")
    # The unnamed statement stays, only the named ones are removed.
    if command.endswith("ALL"):
        execute("")
    print(command, "->", sync())
    print("EXECUTE s ->", simple("EXECUTE s"))

# A command registered by `Parse` and run by the SQL `EXECUTE`. The last one keeps `s`.
for i, command in enumerate(("DEALLOCATE ALL", "DEALLOCATE PREPARE ALL", "DISCARD ALL", "DEALLOCATE s", "DEALLOCATE PREPARE s", "DISCARD PLANS")):
    simple("PREPARE s AS SELECT 1")
    parse(f"cleanup{i}", command)
    sync()
    print(f"{command} by EXECUTE ->", simple(f"EXECUTE cleanup{i}"), "|", simple("EXECUTE s"))

# `ALL` is a name only in quotes.
for name in ("ALL", "all"):
    simple('PREPARE "ALL" AS SELECT 3')
    for command in (f"PREPARE {name} AS SELECT 1", f"EXECUTE {name}"):
        print(command, "->", "Syntax error" if "Syntax error" in simple(command) else "no error")
    print('EXECUTE "ALL" ->', simple('EXECUTE "ALL"'), "|", simple('DEALLOCATE "ALL"'))

parse("", "DEALLOCATE missing")
execute("")
print("DEALLOCATE missing ->", sync())
print("SELECT 1 ->", simple("SELECT 1"))
PYTHON
