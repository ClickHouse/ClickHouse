#!/usr/bin/env python3
"""Writes the functions that ClickHouse executes at startup and in a few common queries, in the order of their first
execution, for `--symbol-ordering-file` of lld. The link of the binary runs it (`link.py`). See README.md.

Usage: generate.py <clickhouse binary with a symbol table> <output file> [directory with config.xml and users.xml]

The configuration defaults to `programs/server` of this repository; it must be of the same version as the binary.
"""

import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from first_execution import trace  # noqa: E402

REPO = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))

# `lld` creates the range extension thunks (`__AArch64ADRPThunk_<function>`) after it has ordered the sections,
# so it cannot place them.
LINKER_THUNK = re.compile(r"__AArch64\w*Thunk_")


# Common query shapes that the server trace runs after the startup: their functions follow the startup functions
# in the list, so the first queries after a cold start read less of the executable.
TRAINING_TABLE = [
    "CREATE TABLE train (id UInt64, t DateTime, d Date, k UInt32, u UInt64, s String, url String, f Float64, i Int16) "
    "ENGINE = MergeTree ORDER BY (k, d, id)",
    "INSERT INTO train SELECT number, toDateTime('2024-01-01 00:00:00') + number * 37 % 31536000, toDate(toDateTime('2024-01-01 00:00:00') + number * 37 % 31536000), "
    "number % 1000, cityHash64(number) % 100000, if(number % 3 = 0, '', concat('w', toString(number % 5000))), "
    "concat('https://site', toString(number % 300), '.example/', toString(number % 20000)), number / 3, number % 7 FROM numbers(1000000)",
]
TRAINING_QUERIES = [
    "SELECT count() FROM train",
    "SELECT count() FROM train WHERE i != 0",
    "SELECT sum(k), count(), avg(f) FROM train",
    "SELECT min(d), max(d) FROM train",
    "SELECT uniqExact(u) FROM train",
    "SELECT k, count() AS c FROM train WHERE i != 0 GROUP BY k ORDER BY c DESC LIMIT 10",
    "SELECT s, count() AS c FROM train WHERE s != '' GROUP BY s ORDER BY c DESC LIMIT 10",
    "SELECT k, s, count() AS c FROM train GROUP BY k, s ORDER BY c DESC LIMIT 10",
    "SELECT count() FROM train WHERE url LIKE '%site1%'",
    "SELECT * FROM train WHERE u = 4242 LIMIT 10",
    "SELECT s FROM train WHERE s != '' ORDER BY t LIMIT 10",
    "SELECT toStartOfMinute(t) AS m, count() FROM train WHERE k = 62 AND d >= '2024-03-01' AND d <= '2024-03-31' "
    "GROUP BY m ORDER BY m LIMIT 10",
]


# The same query shapes over a copy of the table in the file formats that are read directly (`File` tables, `file()`),
# so that the first queries over such files after a cold start do not read the reader code from all over the executable.
# The files are written before the trace by an untraced `clickhouse local`: the writers are not needed by the reads.
TRAINING_FORMATS = [
    # (format, table, file, settings of the writer)
    ("Parquet", "train_parquet", "train.parquet", "output_format_parquet_compression_method = 'snappy'"),
    ("Vortex", "train_vortex", "train.vortex", ""),
]
TRAINING_FORMAT_COLUMNS = ("id UInt64, t DateTime, d Date, k UInt32, u UInt64, s String, url String, f Float64, i Int16, "
                           "k32 Int32, u64 Int64")
TRAINING_FORMAT_SELECT = (
    "SELECT number AS id, toDateTime('2024-01-01 00:00:00') + number * 37 % 31536000 AS t, toDate(t) AS d, "
    "toUInt32(number % 1000) AS k, cityHash64(number) % 100000 AS u, "
    "if(number % 3 = 0, '', concat('w', toString(number % 5000))) AS s, "
    "concat('https://site', toString(number % 300), '.example/', toString(number % 20000)) AS url, number / 3 AS f, "
    "toInt16(number % 7) AS i, toInt32(k) - 500 AS k32, toInt64(u) - 50000 AS u64 FROM numbers(1000000)")
TRAINING_FORMAT_QUERIES = TRAINING_QUERIES + [
    "SELECT k32, count() AS c FROM train WHERE k32 > 0 GROUP BY k32 ORDER BY c DESC LIMIT 10",
    "SELECT sum(u64), avg(k32) FROM train WHERE u64 = 4242",
]


def write_format_files(binary, workdir, user_files):
    """Writes the files of the formats of `TRAINING_FORMATS` that the binary supports (a build can leave some out) with
    an untraced `clickhouse local`, and returns these formats."""
    home = os.path.join(workdir, "writer")
    os.makedirs(home)
    config = os.path.join(home, "config.xml")
    with open(config, "w") as f:
        f.write("<clickhouse></clickhouse>\n")

    def local(query, **kwargs):
        return subprocess.run([binary, "local", "--config-file", config, "--query", query], check=True, timeout=600,
                              env=clean_environment(HOME=home), cwd=home, **kwargs)

    supported = set(local("SELECT name FROM system.formats WHERE is_input AND is_output", capture_output=True,
                          text=True).stdout.split())
    formats = [entry for entry in TRAINING_FORMATS if entry[0] in supported]
    os.makedirs(user_files, exist_ok=True)
    for fmt, _, file, settings in formats:
        query = f"{TRAINING_FORMAT_SELECT} INTO OUTFILE '{os.path.join(user_files, file)}' FORMAT {fmt}"
        if settings:
            query += f" SETTINGS {settings}"
        local(query, stdout=subprocess.DEVNULL)
    return formats


def format_training_queries(formats):
    """The table definitions and the queries over the files of `formats`."""
    result = []
    for fmt, table, file, _ in formats:
        result.append(f"CREATE TABLE {table} ({TRAINING_FORMAT_COLUMNS}) ENGINE = File({fmt}, '{file}')")
        result += [re.sub(r"\btrain\b", table, text) for text in TRAINING_FORMAT_QUERIES]
        result.append(f"SELECT count(), sum(k) FROM file('{file}', {fmt})")
    return result


def free_ports(count):
    sockets = []
    for _ in range(count):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        sockets.append(s)
    ports = [s.getsockname()[1] for s in sockets]
    for s in sockets:
        s.close()
    return ports


def clean_environment(**variables):
    """The environment without the settings of ClickHouse (e.g. `CLICKHOUSE_USER` of the client) and the directories of
    the user (e.g. `XDG_DATA_HOME`, where `clickhouse local` keeps its data): the trace runs in the build, and its result
    must not depend on them."""
    env = {name: value for name, value in os.environ.items() if not name.startswith(("CLICKHOUSE_", "XDG_"))}
    env.update(variables)
    return env


def trace_local(binary, workdir):
    """`clickhouse local` running a trivial query."""
    home = os.path.join(workdir, "local")
    os.makedirs(home)
    # Without it, `clickhouse local` would read the configuration of the system (`/etc/clickhouse-local`).
    config = os.path.join(home, "config.xml")
    with open(config, "w") as f:
        f.write("<clickhouse></clickhouse>\n")
    return trace(binary, ["local", "--config-file", config, "--query", "SELECT 1"], env=clean_environment(HOME=home),
                 cwd=home)


def trace_server(binary, workdir, config_source):
    """`clickhouse server` with the packaged configuration: the startup up to accepting connections,
    a trivial query over HTTP, the training queries over HTTP and the native protocol, and the shutdown."""
    root = os.path.join(workdir, "server")
    config_dir = os.path.join(root, "config")
    os.makedirs(os.path.join(config_dir, "config.d"))
    for name in ("config.xml", "users.xml"):
        with open(os.path.join(config_source, name)) as src, open(os.path.join(config_dir, name), "w") as dst:
            dst.write(src.read())

    http, tcp, mysql, postgresql, interserver = free_ports(5)
    data = os.path.join(root, "data")
    with open(os.path.join(config_dir, "config.d", "startup_symbol_order.xml"), "w") as f:
        f.write(f"""<clickhouse>
    <logger>
        <log>{root}/log/clickhouse-server.log</log>
        <errorlog>{root}/log/clickhouse-server.err.log</errorlog>
    </logger>
    <listen_host>127.0.0.1</listen_host>
    <http_port>{http}</http_port>
    <tcp_port>{tcp}</tcp_port>
    <mysql_port>{mysql}</mysql_port>
    <postgresql_port>{postgresql}</postgresql_port>
    <interserver_http_port>{interserver}</interserver_http_port>
    <path>{data}/</path>
    <tmp_path>{data}/tmp/</tmp_path>
    <user_files_path>{data}/user_files/</user_files_path>
    <format_schema_path>{data}/format_schemas/</format_schema_path>
    <custom_cached_disks_base_directory>{data}/caches/</custom_cached_disks_base_directory>
    <user_directories>
        <local_directory>
            <path>{data}/access/</path>
        </local_directory>
    </user_directories>
    <!-- The breakpoints of the tracer modify the code. -->
    <skip_binary_checksum_checks>true</skip_binary_checksum_checks>
    <mlock_executable>false</mlock_executable>
    <!-- The isolation runs a child process, and can run the server in it: the tracer follows only the threads of the
         process that it starts, and the child would inherit the breakpoints. -->
    <filesystem_isolation>disabled</filesystem_isolation>
</clickhouse>
""")

    formats = write_format_files(binary, workdir, os.path.join(data, "user_files"))

    # Without it, the client would read the configuration of the user (`~/.clickhouse-client`) or of the system.
    client_config = os.path.join(root, "client.xml")
    with open(client_config, "w") as f:
        f.write("<clickhouse></clickhouse>\n")

    def query(text, timeout=10):
        request = urllib.request.Request(f"http://127.0.0.1:{http}/", data=text.encode())
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.read()

    ready = []
    errors = []

    def drive(pid):
        """Waits until the server accepts queries, runs the training queries, and stops the server."""
        deadline = time.monotonic() + 600
        while time.monotonic() < deadline:
            try:
                if query("SELECT 1").strip() == b"1":
                    ready.append(True)
                    break
            except OSError:
                pass
            time.sleep(0.1)
        if ready:
            try:
                for text in TRAINING_TABLE + TRAINING_QUERIES:
                    query(text, timeout=600)
                for text in TRAINING_QUERIES:
                    subprocess.run([binary, "client", "--config-file", client_config, "--host", "127.0.0.1",
                                    "--port", str(tcp), "--query", text],
                                   check=True, stdout=subprocess.DEVNULL, timeout=600,
                                   env=clean_environment(HOME=root), cwd=root)
                for text in format_training_queries(formats):
                    subprocess.run([binary, "client", "--config-file", client_config, "--host", "127.0.0.1",
                                    "--port", str(tcp), "--query", text],
                                   check=True, stdout=subprocess.DEVNULL, timeout=600,
                                   env=clean_environment(HOME=root), cwd=root)
            except Exception as e:
                errors.append(repr(e))
        os.kill(pid, signal.SIGTERM)

    # The watchdog would fork the server, and the child would inherit the breakpoints without a tracer.
    env = clean_environment(CLICKHOUSE_WATCHDOG_ENABLE="0")
    order = trace(binary, ["server", "--config-file", os.path.join(config_dir, "config.xml")],
                  env=env, cwd=root, on_started=drive)
    if not ready:
        raise RuntimeError(f"the server did not start{error_log_tail(root)}")
    if errors:
        raise RuntimeError(f"a training query failed: {errors[0]}{error_log_tail(root)}")
    return order


def error_log_tail(root, lines=50):
    """The end of the error log of the server: its directory is removed with the temporary directory of the trace."""
    path = os.path.join(root, "log", "clickhouse-server.err.log")
    if not os.path.exists(path):
        return ", the server wrote no error log"
    with open(path, errors="replace") as f:
        tail = f.readlines()[-lines:]
    return ", the end of its error log:\n" + "".join(tail)


def main():
    if len(sys.argv) not in (3, 4):
        sys.exit(__doc__)
    binary = os.path.abspath(sys.argv[1])
    output = sys.argv[2]
    config_source = sys.argv[3] if len(sys.argv) == 4 else os.path.join(REPO, "programs", "server")

    with tempfile.TemporaryDirectory() as workdir:
        local = [name for name in trace_local(binary, workdir) if not LINKER_THUNK.match(name)]
        server = [name for name in trace_server(binary, workdir, config_source) if not LINKER_THUNK.match(name)]

    # `clickhouse local` first: its functions are a prefix of what the server runs, mostly.
    order = dict.fromkeys(local + server)
    with open(output, "w") as f:
        f.write("".join(name + "\n" for name in order))
    print(f"{len(dict.fromkeys(local))} functions for `clickhouse local`, {len(dict.fromkeys(server))} for the server, "
          f"{len(order)} in total -> {output}")


if __name__ == "__main__":
    main()
