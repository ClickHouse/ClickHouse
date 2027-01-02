#!/usr/bin/env python3
"""Writes the functions that ClickHouse executes at startup, in a few common queries and under a short Keeper load,
in the order of their first execution, for `--symbol-ordering-file` of lld. The link of the binary runs it
(`link.py`). See README.md.

Usage: generate.py <clickhouse binary with a symbol table> <output file> [directory with config.xml and users.xml]

The configuration defaults to `programs/server` of this repository; it must be of the same version as the binary.
"""

import concurrent.futures
import contextlib
import ctypes
import mmap
import multiprocessing
import os
import re
import select
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from first_execution import trace  # noqa: E402

REPO = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))

# `lld` creates the range extension thunks (`__AArch64ADRPThunk_<function>`) after it has ordered the sections,
# so it cannot place them.
LINKER_THUNK = re.compile(r"__AArch64\w*Thunk_")


# Common query shapes that the server trace runs after the startup: their functions follow the startup functions
# in the list, so the first queries after a cold start read less of the executable.
TRAINING_TABLE = [
    "CREATE TABLE train (id UInt64, t DateTime, d Date, k UInt32, u UInt64 CODEC(ZSTD(3)), s String CODEC(ZSTD(3)), "
    "url String CODEC(ZSTD(3)), f Float64, i Int16) "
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
    "SELECT max(toString(u)), max(toString(u - 50000)), max(toString(toUInt32(u))), max(toString(toInt32(u - 50000))), "
    "max(toString(f)), max(toString(f * 1e13)) FROM train",
    "SELECT count(), sum(b.c) FROM train AS a INNER JOIN (SELECT k, count() AS c FROM train WHERE i = 1 GROUP BY k) AS b ON a.k = b.k",
    "SELECT count(), max(b.s) FROM train AS a LEFT JOIN (SELECT id, s FROM train WHERE id % 10 = 0) AS b ON a.id = b.id",
    "SELECT dateTrunc('hour', t) AS h, sum(u) FROM train WHERE k BETWEEN 20 AND 33 AND i = 0 GROUP BY h ORDER BY h LIMIT 25",
    "SELECT i, k, count() FROM train WHERE k = 30 AND d BETWEEN '2024-01-03' AND '2024-01-21' AND i != 0 "
    "GROUP BY i, k ORDER BY count() DESC LIMIT 20",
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
    "SELECT k32, count() FROM train WHERE k32 = 30 AND d BETWEEN '2024-01-03' AND '2024-01-21' AND i = 0 GROUP BY k32",
]


# A skewed tenant key and sparse flags exercise pruning and filtering in multiple parts.
TRAINING_EVENTS = [
    "CREATE TABLE events (tenant Int32, day Date CODEC(T64, LZ4), ts DateTime, kind Int16 CODEC(T64, LZ4), "
    "ok Bool, retry Int16, path String CODEC(ZSTD(1))) ENGINE = MergeTree ORDER BY (tenant, day, ts)",
    *[f"INSERT INTO events SELECT toInt32(if(number % 4, 1, number % 251)), toDate(t), "
      f"toDateTime('2025-01-01') + cityHash64(number + 1) % 7776000 AS t, number % 1024, "
      f"number % 101 != 0, number % 71 = 0, concat('/items/', toString(cityHash64(number) % 400000), '/overview') "
      f"FROM numbers({start}, 524288)" for start in (0, 524288)],
    "SELECT path, count(*) AS n FROM events WHERE tenant = 1 AND day BETWEEN '2025-01-07' AND '2025-03-18' "
    "AND ok != 0 AND retry = 0 AND path != '' GROUP BY path ORDER BY n DESC LIMIT 20",
    "SELECT kind, tenant, count(*) AS n FROM events WHERE tenant = 1 AND day BETWEEN '2025-01-02' AND '2025-01-23' "
    "AND retry != 0 AND ok != 0 GROUP BY kind, tenant ORDER BY n DESC LIMIT 20 OFFSET 100 SETTINGS log_comment = 'event summary'",
    "SELECT dateTrunc('hour', ts) AS h, count(*) FROM events WHERE tenant = 1 AND day BETWEEN '2025-02-01' AND '2025-02-20' "
    "AND retry = 0 AND ok != 0 GROUP BY h ORDER BY h LIMIT 20 OFFSET 200",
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


def trace_server(binary, workdir, config_source, ports):
    """`clickhouse server` with the packaged configuration: the startup up to accepting connections,
    a trivial query over HTTP, the training queries over HTTP and the native protocol, and the shutdown."""
    root = os.path.join(workdir, "server")
    config_dir = os.path.join(root, "config")
    os.makedirs(os.path.join(config_dir, "config.d"))
    for name in ("config.xml", "users.xml"):
        with open(os.path.join(config_source, name)) as src, open(os.path.join(config_dir, name), "w") as dst:
            dst.write(src.read())

    http, tcp, mysql, postgresql, interserver = ports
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
                for text in format_training_queries(formats) + TRAINING_EVENTS:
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
    error_log = os.path.join(root, "log", "clickhouse-server.err.log")
    if not ready:
        raise RuntimeError(f"the server did not start{error_log_tail(error_log)}")
    if errors:
        raise RuntimeError(f"a training query failed: {errors[0]}{error_log_tail(error_log)}")
    return order


# The `keeper-bench` workload of the Keeper trace. It is XML, not YAML, because a build can be without `yaml-cpp`.
KEEPER_BENCH = """<clickhouse>
    <connections>
        <operation_timeout_ms>10000</operation_timeout_ms>
        <connection_timeout_ms>10000</connection_timeout_ms>
        <connection>
            <host>127.0.0.1:{port}</host>
            <sessions>4</sessions>
        </connection>
        <connection>
            <host>127.0.0.1:{port}</host>
            <sessions>4</sessions>
            <use_compression>true</use_compression>
            <use_xid_64>true</use_xid_64>
        </connection>
    </connections>
    <concurrency>8</concurrency>
    <pipeline_depth>4</pipeline_depth>
    <report_delay>0</report_delay>
    <continue_on_error>false</continue_on_error>
    <setup>
        <node>
            <name>{root}</name>
            <node>
                <name>train</name>
                <node>
                    <repeat>200</repeat>
                    <tag>nodes</tag>
                    <name><random_string><size>16</size></random_string></name>
                    <data><random_string><size>32</size></random_string></data>
                </node>
            </node>
            <node>
                <name>create</name>
            </node>
            <node>
                <name>multi</name>
            </node>
        </node>
    </setup>
    <generator>
        <requests>
            <get>
                <weight>4</weight>
                <path><tagged>nodes</tagged></path>
            </get>
            <set>
                <weight>2</weight>
                <path><tagged>nodes</tagged></path>
                <data><random_string><size>32</size></random_string></data>
            </set>
            <create>
                <path>/{root}/create</path>
                <name_length>16</name_length>
                <remove_factor>0.5</remove_factor>
            </create>
            <list>
                <path>/{root}/train</path>
            </list>
            <multi>
                <size>4</size>
                <get>
                    <path><tagged>nodes</tagged></path>
                </get>
            </multi>
            <multi>
                <create>
                    <path>/{root}/multi</path>
                    <name_length>16</name_length>
                    <remove_factor>0.5</remove_factor>
                </create>
                <set>
                    <path><tagged>nodes</tagged></path>
                    <data><random_string><size>32</size></random_string></data>
                </set>
            </multi>
        </requests>
    </generator>
</clickhouse>
"""

# The entry points of `clickhouse keeper` and `clickhouse keeper-bench`: a build can be without either.
KEEPER_ENTRY_POINTS = ("_Z25mainEntryClickHouseKeeperiPPc", "_Z30mainEntryClickHouseKeeperBenchiPPc")

# The requests of the Keeper workload: the trace fails if `keeper-bench` completed fewer.
KEEPER_REQUESTS = 1000


def has_keeper(binary):
    with open(binary, "rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as elf:
        return all(elf.find(b"\0" + name.encode() + b"\0") != -1 for name in KEEPER_ENTRY_POINTS)


def keeper_command(port, command):
    """The answer of the Keeper on `port` to a four-letter command."""
    with socket.create_connection(("127.0.0.1", port), timeout=1) as s:
        s.sendall(command)
        answer = b""
        while chunk := s.recv(65536):
            answer += chunk
    return answer.decode(errors="replace")


def trace_keeper(binary, workdir, ports):
    """`clickhouse keeper` with one node: the startup, a short load of reads, writes, lists and multi requests from
    `keeper-bench` over plain and compressed sessions, and the shutdown."""
    root = os.path.join(workdir, "keeper")
    os.makedirs(root)
    port, raft_port = ports
    log_storage_path = os.path.join(root, "coordination", "log")
    config = os.path.join(root, "config.xml")
    with open(config, "w") as f:
        f.write(f"""<clickhouse>
    <logger>
        <log>{root}/log/clickhouse-keeper.log</log>
        <errorlog>{root}/log/clickhouse-keeper.err.log</errorlog>
    </logger>
    <listen_host>127.0.0.1</listen_host>
    <!-- The Raft port listens on all interfaces without it. -->
    <interserver_listen_host>127.0.0.1</interserver_listen_host>
    <path>{root}/data/</path>
    <skip_binary_checksum_checks>true</skip_binary_checksum_checks>
    <mlock_executable>false</mlock_executable>
    <keeper_server>
        <tcp_port>{port}</tcp_port>
        <server_id>1</server_id>
        <log_storage_path>{log_storage_path}</log_storage_path>
        <snapshot_storage_path>{root}/coordination/snapshots</snapshot_storage_path>
        <digest_enabled>true</digest_enabled>
        <coordination_settings>
            <force_sync>false</force_sync>
            <use_xid_64>true</use_xid_64>
            <heart_beat_interval_ms>0</heart_beat_interval_ms>
            <election_timeout_lower_bound_ms>0</election_timeout_lower_bound_ms>
            <election_timeout_upper_bound_ms>0</election_timeout_upper_bound_ms>
        </coordination_settings>
        <raft_configuration>
            <server>
                <id>1</id>
                <hostname>127.0.0.1</hostname>
                <port>{raft_port}</port>
            </server>
        </raft_configuration>
    </keeper_server>
</clickhouse>
""")
    bench_config = os.path.join(root, "bench.xml")
    with open(bench_config, "w") as f:
        # The setup of `keeper-bench` removes its root node first: a name of its own keeps it from removing the nodes
        # of another Keeper that listens on the port.
        f.write(KEEPER_BENCH.format(port=port, root=f"startup_symbol_order_{uuid.uuid4().hex}"))

    ready = []
    errors = []
    loaded = []
    driven = threading.Event()

    def is_traced_keeper():
        return f"log_storage_path={log_storage_path}\n" in keeper_command(port, b"conf")

    def drive(pid):
        """Waits until the traced Keeper answers on its port, runs the load, and stops Keeper. Another process can
        take the port between `free_ports` and the start of Keeper, or after Keeper exits: the load runs only after
        the Keeper with the storage path of this trace answers on the port, and counts only if that Keeper still
        answers after it. Keeper is signalled by its descriptor, so the signal cannot reach another process that gets
        its id after the trace has reaped it, and by its id only where there are no descriptors of processes."""
        try:
            process = os.pidfd_open(pid)
        except (OSError, AttributeError) as e:
            errors.append(f"cannot open a descriptor of the process of Keeper: {e!r}")
            os.kill(pid, signal.SIGTERM)
            driven.set()
            return
        try:
            deadline = time.monotonic() + 600
            while time.monotonic() < deadline:
                with contextlib.suppress(OSError):
                    if is_traced_keeper():
                        ready.append(True)
                        break
                if select.select([process], [], [], 0)[0]:
                    break
                time.sleep(0.1)
            if ready:
                bench = subprocess.run([binary, "keeper-bench", "--config", bench_config,
                                        "--iterations", str(KEEPER_REQUESTS)],
                                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=600,
                                       env=clean_environment(HOME=root), cwd=root)
                # `keeper-bench` exits with 0 after some errors, so the check is the requests it completed without
                # errors, and that the Keeper of this trace received at least as many.
                completed = re.search(r"^Total: read (\d+), write (\d+)$", bench.stdout, re.M)
                completed = int(completed.group(1)) + int(completed.group(2)) if completed else 0
                received = re.search(r"^Received: (\d+)$", keeper_command(port, b"srvr"), re.M)
                received = int(received.group(1)) if received else 0
                if not is_traced_keeper():
                    errors.append("another process answered on the port of Keeper after the load")
                elif bench.returncode != 0 or completed < KEEPER_REQUESTS or received < KEEPER_REQUESTS:
                    errors.append(f"keeper-bench exited with {bench.returncode} and completed {completed} requests "
                                  f"without errors, Keeper received {received}:\n{bench.stdout[-3000:]}")
                else:
                    loaded.append(True)
        except Exception as e:
            errors.append(repr(e))
        finally:
            # Keeper exits by itself when it cannot listen on its port.
            if not select.select([process], [], [], 0)[0]:
                try:
                    signal.pidfd_send_signal(process, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                except (OSError, AttributeError):
                    os.kill(pid, signal.SIGTERM)
            os.close(process)
            driven.set()

    env = clean_environment(CLICKHOUSE_WATCHDOG_ENABLE="0")
    order = trace(binary, ["keeper", "--config-file", config], env=env, cwd=root, on_started=drive)
    error_log = os.path.join(root, "log", "clickhouse-keeper.err.log")
    # Keeper can exit before the load is checked: the trace counts only once the driver is done.
    driven.wait(timeout=600)
    if not ready:
        raise RuntimeError(f"Keeper did not start{error_log_tail(error_log)}")
    if errors:
        raise RuntimeError(f"the Keeper load failed: {errors[0]}{error_log_tail(error_log)}")
    if not loaded:
        raise RuntimeError(f"Keeper exited before its load was checked{error_log_tail(error_log)}")
    return order


def error_log_tail(path, lines=50):
    """The end of an error log: its directory is removed with the temporary directory of the trace."""
    if not os.path.exists(path):
        return ", no error log was written"
    with open(path, errors="replace") as f:
        tail = f.readlines()[-lines:]
    return ", the end of its error log:\n" + "".join(tail)


PR_SET_PDEATHSIG = 1


def die_with_generator(generator):
    """Makes a process of a trace exit when the generator exits, e.g. when the link is cancelled: the program that it
    traces exits with it (`PTRACE_O_EXITKILL`)."""
    if ctypes.CDLL(None, use_errno=True).prctl(PR_SET_PDEATHSIG, signal.SIGKILL) != 0:
        raise OSError(ctypes.get_errno(), "prctl(PR_SET_PDEATHSIG) failed")
    if os.getppid() != generator:
        os._exit(1)


def main():
    if len(sys.argv) not in (3, 4):
        sys.exit(__doc__)
    binary = os.path.abspath(sys.argv[1])
    output = sys.argv[2]
    config_source = sys.argv[3] if len(sys.argv) == 4 else os.path.join(REPO, "programs", "server")

    # The ports of all traces at once: the traces run at the same time, and must not get the same ones.
    ports = free_ports(7)
    context = multiprocessing.get_context("fork")
    with tempfile.TemporaryDirectory() as workdir:
        with concurrent.futures.ProcessPoolExecutor(max_workers=3, mp_context=context, initializer=die_with_generator,
                                                    initargs=(os.getpid(),)) as pool:
            traces = [pool.submit(trace_local, binary, workdir),
                      pool.submit(trace_server, binary, workdir, config_source, ports[:5])]
            if has_keeper(binary):
                traces.append(pool.submit(trace_keeper, binary, workdir, ports[5:]))
            results = [[name for name in future.result() if not LINKER_THUNK.match(name)] for future in traces]
    local, server = results[0], results[1]
    keeper = results[2] if len(results) == 3 else []

    # `clickhouse local` first: its functions are a prefix of what the server runs, mostly.
    order = dict.fromkeys(local + server + keeper)
    with open(output, "w") as f:
        f.write("".join(name + "\n" for name in order))
    print(f"{len(dict.fromkeys(local))} functions for `clickhouse local`, {len(dict.fromkeys(server))} for the server, "
          f"{len(dict.fromkeys(keeper))} for Keeper, {len(order)} in total -> {output}")


if __name__ == "__main__":
    main()
