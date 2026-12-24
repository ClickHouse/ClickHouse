"""A local cluster for the Kafka endpoint: three Keeper processes and any number of replicas, on addresses 127.0.<subnet>.x."""
import http.client
import json
import os
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HTTP, TCP, INTERSERVER, KEEPER, RAFT, KAFKA, DELAY = 18123, 19000, 19009, 19181, 19234, 19092, 19182
CPUS = os.cpu_count()

COLUMNS = """topic String, partition_id Int32, batch_id UUID, ordinal UInt32, timestamp_ms Int64, inserted_at DateTime64(3, 'UTC'),
    key Nullable(String), value Nullable(String), headers Array(Tuple(String, Nullable(String)))"""
ORDER = "(topic, partition_id, inserted_at, batch_id, ordinal)"
# The offset of a record, and the position of its block.
BLOCK = f"(toInt64(toUInt16(toDate(inserted_at))) * {1 << 27} + _block_number)"
SCRATCHES, SUBNETS = [], set()  # Of all clusters of this process.
OFFSET = f"({BLOCK} * {1 << 20} + ordinal)"
SETTINGS = (
    "assign_kafka_offsets = 1, enable_block_number_column = 1, enable_block_offset_column = 1, add_minmax_index_for_block_number_column = 1, "
    "part_minmax_index_columns = 'with_block_number_offset', "
    # A killed server can have a part that is not in Keeper yet. That is more than half of these tiny tables, and then the server would
    # leave the decision to the operator.
    "replicated_max_ratio_of_wrong_parts = 1"
)


class Process:
    def __init__(self, name, host, binary, mode, config, scratch, port, cpus=None, enter=lambda name: []):
        self.name, self.host, self.port, self.cpus = name, host, port, cpus
        self.root = scratch / name
        self.root.mkdir()
        self.config = self.root / "config.xml"
        self.config.write_text(config.replace("@ROOT@", str(self.root)))
        self.command = [*enter(name), str(binary), mode, "--config-file", str(self.config)]
        self.log = self.root / "server.log"
        self.process = None

    def start(self, wait=True):
        with self.log.open("ab") as log:
            self.process = subprocess.Popen(
                self.command, cwd=self.root, stdout=log, stderr=log, env={**os.environ, "CLICKHOUSE_WATCHDOG_ENABLE": "0"},
                preexec_fn=(lambda: os.sched_setaffinity(0, self.cpus)) if self.cpus else None)
        if wait:
            self.wait()

    def wait(self, timeout=60):
        deadline = time.monotonic() + timeout
        while True:
            if self.process.poll() is not None:
                raise RuntimeError(f"{self.name} exited with {self.process.returncode}:\n{self.log.read_text(errors='replace')[-3000:]}")
            try:
                socket.create_connection((self.host, self.port), timeout=1).close()
                return
            except OSError:
                if time.monotonic() > deadline:
                    raise TimeoutError(f"{self.name} does not listen on {self.host}:{self.port}")
                time.sleep(0.02)

    def signal(self, number):
        self.process.send_signal(number)

    def stop(self, kill=False):
        if self.process and self.process.poll() is None:
            self.signal(signal.SIGKILL if kill else signal.SIGTERM)
            try:
                self.process.wait(60)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
                raise RuntimeError(f"{self.name} did not shut down in 60 s")

    def restart(self, kill=True):
        self.stop(kill)
        self.start()

    def cpu(self):
        fields = Path(f"/proc/{self.process.pid}/stat").read_text().rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")

    def rss_mb(self):
        return int(Path(f"/proc/{self.process.pid}/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE") >> 20


class Delay:
    """Between the first replica and its Keeper: can deliver requests after their connection is broken."""

    def __init__(self, host):
        self.host, self.held, self.links, self.lock = host, None, [], threading.Lock()
        self.listener = socket.create_server((host, DELAY))
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            try:
                client = self.listener.accept()[0]
                keeper = socket.create_connection((self.host, KEEPER))
            except OSError:
                return
            self.links.append((client, keeper))
            threading.Thread(target=self.forward, args=(client, keeper, True), daemon=True).start()
            threading.Thread(target=self.forward, args=(keeper, client, False), daemon=True).start()

    def forward(self, source, target, is_request):
        try:
            while data := source.recv(1 << 16):
                with self.lock:
                    if is_request and self.held is not None:
                        self.held.append((target, data))
                        continue
                target.sendall(data)
        except OSError:
            pass

    def hold(self):
        self.held = []

    def disconnect(self):
        """The Keeper does not notice. The replica has to use another one."""
        self.listener.shutdown(socket.SHUT_RDWR)  # Only this wakes `accept`.
        self.listener.close()
        for client, _ in self.links:
            client.shutdown(socket.SHUT_RDWR)

    def deliver(self):
        with self.lock:
            for target, data in self.held:
                target.sendall(data)
            self.held = None


class Replica(Process):
    def query(self, sql, ignore_error=False, timeout=120, **settings):
        connection = http.client.HTTPConnection(self.host, HTTP, timeout=timeout)
        try:
            connection.request("POST", "/?" + "&".join(f"{k}={v}" for k, v in settings.items()), sql.encode())
            response = connection.getresponse()
            body = response.read().decode(errors="replace")
        finally:
            connection.close()
        if response.status != 200 and not ignore_error:
            raise RuntimeError(f"{self.name}: {sql[:300]}\n{body[:1500]}")
        return body.rstrip("\n")


class Cluster:
    """`load_cpus` keeps the load generator away from the servers in timed runs."""

    def __init__(self, binary, subnet=0, replicas=2, partitions=1, topics="orders,payments", buckets=0, endpoint="", keepers=3, session_timeout_ms=10000,
                 timed=False, table_settings="", server_config="", protocols="", default_user="default", profile="", connect_to=None, delay_keeper=False,
                 network=None, enter=lambda name: []):
        """`network` is the first three numbers of the addresses. `enter` returns the command that runs a process in its network namespace."""
        network = network or f"127.0.{subnet}"
        self.binary, self.subnet, self.partitions, self.buckets = Path(binary).resolve(), subnet, partitions, buckets
        self.table_settings = table_settings
        runs = ROOT / "tmp/kafka-broker"
        runs.mkdir(parents=True, exist_ok=True)
        self.scratch = Path(tempfile.mkdtemp(prefix="cluster_", dir=runs))
        SCRATCHES.append(self.scratch)
        SUBNETS.add(subnet)
        self.keep = False
        self.loads = []
        half = CPUS // 4
        self.server_cpus = set(range(half)) | set(range(2 * half, 3 * half)) if timed else None
        self.load_cpus = ",".join(str(x) for x in range(CPUS) if x not in self.server_cpus) if timed else None
        quorum = "".join(f"<server><id>{i}</id><hostname>{network}.{10 + i}</hostname><port>{RAFT}</port></server>" for i in range(1, keepers + 1))
        nodes = "".join(f"<node><host>{network}.{10 + i}</host><port>{KEEPER}</port></node>" for i in range(1, keepers + 1))
        # Latency depends a lot on whether a replica is connected to the leader. In timed runs Keeper 1 always leads, and
        # `connect_to` has the number of the Keeper for each replica.
        if timed:
            connect_to = connect_to or [2] * replicas
        self.connect_to = connect_to
        self.delay = Delay(f"{network}.{10 + connect_to[0]}") if delay_keeper else None

        def keeper_nodes(replica):
            if not connect_to:
                return nodes
            first = connect_to[replica - 1]
            if delay_keeper and replica == 1:
                first_port = DELAY
            else:
                first_port = KEEPER
            order = [first] + [i for i in range(1, keepers + 1) if i != first]
            return "<zookeeper_load_balancing>in_order</zookeeper_load_balancing>" + "".join(
                f"<node><host>{network}.{10 + i}</host><port>{first_port if i == first else KEEPER}</port></node>" for i in order)

        port = f"<port>{KAFKA}</port>"
        listen = "" if port in protocols else port  # Another layer, such as TLS, can have it.
        brokers = ",".join(f"{i}@{network}.{i}:{KAFKA}" for i in range(1, replicas + 1))
        self.keepers = [
            Process(f"keeper{i}", f"{network}.{10 + i}", self.binary, "keeper", f"""<clickhouse>
    <logger><level>warning</level><console>1</console></logger>
    <listen_host>{network}.{10 + i}</listen_host><interserver_listen_host>{network}.{10 + i}</interserver_listen_host>
    <keeper_server>
        <tcp_port>{KEEPER}</tcp_port><server_id>{i}</server_id>
        <log_storage_path>@ROOT@/log</log_storage_path><snapshot_storage_path>@ROOT@/snapshots</snapshot_storage_path>
        <coordination_settings><force_sync>1</force_sync></coordination_settings>
        <raft_configuration>{quorum}</raft_configuration>
    </keeper_server>
</clickhouse>""", self.scratch, KEEPER, self.server_cpus, enter)
            for i in range(1, keepers + 1)]
        self.replicas = [
            Replica(f"replica{i}", f"{network}.{i}", self.binary, "server", f"""<clickhouse>
    <logger><level>{os.environ.get("KAFKA_CHECK_LOG_LEVEL", "information")}</level><console>1</console></logger>
    <path>@ROOT@/data/</path><tmp_path>@ROOT@/tmp/</tmp_path><user_files_path>@ROOT@/files/</user_files_path>
    <format_schema_path>@ROOT@/schemas/</format_schema_path>
    <listen_host>{network}.{i}</listen_host>
    <tcp_port>{TCP}</tcp_port><http_port>{HTTP}</http_port>
    <interserver_http_port>{INTERSERVER}</interserver_http_port><interserver_http_host>{network}.{i}</interserver_http_host>
    <max_connections>20000</max_connections><keep_alive_timeout>1</keep_alive_timeout>
    <zookeeper>{keeper_nodes(i)}<session_timeout_ms>{session_timeout_ms}</session_timeout_ms></zookeeper>
    <macros><replica>r{i}</replica></macros>
    <enforce_keeper_component_tracking>1</enforce_keeper_component_tracking>
    <enable_kafka_protocol>1</enable_kafka_protocol>
    <skip_check_for_incorrect_settings>1</skip_check_for_incorrect_settings>
    <user_directories><users_xml><path>@ROOT@/config.xml</path></users_xml><local_directory><path>@ROOT@/access/</path></local_directory></user_directories>
    <query_log><database>system</database><table>query_log</table></query_log>
    <profiles><default>{profile}</default></profiles><quotas><default/></quotas>
    <users><default><password/><networks><ip>127.0.0.0/8</ip><ip>10.0.0.0/8</ip></networks><profile>default</profile><quota>default</quota>
        <access_management>1</access_management></default></users>
    <protocols><kafka>
        <type>kafka</type>{listen}<default_session_user>{default_user}</default_session_user>
        <database>default</database><table>kafka_log</table><topics>{topics}</topics><partitions>{partitions}</partitions>
        <broker_id>{i}</broker_id><brokers>{brokers}</brokers>{endpoint}
    </kafka>{protocols}</protocols>{server_config}
</clickhouse>""", self.scratch, TCP, self.server_cpus, enter)
            for i in range(1, replicas + 1)]
        self.a, self.b = self.replicas[0], self.replicas[1 % replicas]
        self.oracle = self.scratch / "acknowledged"

    def __enter__(self):
        try:
            for processes in (self.keepers, self.replicas):
                for process in processes:
                    process.start(wait=False)
                for process in processes:
                    process.wait()
                if processes is self.keepers and self.connect_to:
                    self.lead_with_first_keeper()
            if self.connect_to:
                actual = [int(r.query("SELECT host FROM system.zookeeper_connection").rsplit(".", 1)[-1]) - 10 for r in self.replicas]
                assert actual == self.connect_to and self.keeper_leader() is self.keepers[0], (actual, self.keeper_leader())
            self.create()
        except BaseException:
            self.__exit__()
            raise
        return self

    def __exit__(self, *_):
        for load in self.loads:
            if load.poll() is None:
                load.kill()
        for process in self.replicas + self.keepers:
            if process.process and process.process.poll() is None:
                process.process.send_signal(signal.SIGCONT)
                process.process.kill()
                process.process.wait()
        if not self.keep:
            shutil.rmtree(self.scratch, ignore_errors=True)

    def create(self, name="kafka_log", replicas=None):
        partition = "PARTITION BY toDate(inserted_at)"
        if self.buckets:
            partition = f"PARTITION BY (toDate(inserted_at), cityHash64(topic, partition_id) % {self.buckets})"
        for replica in replicas or self.replicas:
            deadline = time.monotonic() + 30
            while True:  # Keeper may still be electing a leader.
                try:
                    replica.query(f"CREATE TABLE {name} ({COLUMNS}) ENGINE = ReplicatedMergeTree('/{name}', '{{replica}}') {partition} "
                                  f"ORDER BY {ORDER} SETTINGS {SETTINGS}{self.table_settings}")
                    break
                except RuntimeError as error:
                    if "KEEPER" not in str(error) or time.monotonic() > deadline:
                        raise
                    time.sleep(0.1)

    def start_day(self, days, name="kafka_log"):
        """Like a replica whose clock is ahead by this many days. Returns the day."""
        day = int(self.b.query(f"SELECT value FROM system.zookeeper WHERE path = '/{name}' AND name = 'kafka_day'")) + days
        subprocess.run([self.binary, "keeper-client", "-h", self.keepers[0].host, "-p", str(KEEPER), "-q", f"set '/{name}/kafka_day' '{day}'"],
                       check=True, capture_output=True)
        return day

    def sync(self):
        for replica in self.replicas:
            replica.query("SYSTEM SYNC REPLICA kafka_log")

    def lead_with_first_keeper(self):
        """All Keepers keep their votes, so a commit still needs two disks."""
        deadline = time.monotonic() + 20
        while (leader := self.keeper_leader()) is not self.keepers[0]:
            assert time.monotonic() < deadline, "Keeper 1 did not become the leader"
            if leader:
                with socket.create_connection((self.keepers[0].host, KEEPER), timeout=2) as s:
                    s.sendall(b"rqld")
                    s.makefile("rb").read()
            time.sleep(0.2)

    def keeper_leader(self):
        for keeper in self.keepers:
            try:
                with socket.create_connection((keeper.host, KEEPER), timeout=1) as s:
                    s.sendall(b"mntr")
                    if b"zk_server_state\tleader" in s.makefile("rb").read():
                        return keeper
            except OSError:
                pass
        return None

    # --- load ---

    def load_command(self, **options):
        options = {"produce_to": self.a.host, "consume_from": self.b.host, "log": self.oracle, "partitions": self.partitions, "port": KAFKA, **options}
        flags = ["--" + name.replace("_", "-") for name in ("faults", "idempotent", "hide_ids", "text") if options.pop(name, False)]
        return [*(["taskset", "-c", self.load_cpus] if self.load_cpus else []), str(ROOT / "tmp/kafka-broker/load"), *flags,
                *(str(x) for k, v in options.items() for x in ("--" + k.replace("_", "-"), v))]

    def start_chat(self, mode, host, **options):
        command = [*(["taskset", "-c", self.load_cpus] if self.load_cpus else []), str(ROOT / "tmp/kafka-broker/chat"), mode, host]
        self.loads.append(subprocess.Popen([*command, *(f"{k}={v}" for k, v in options.items())], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
        return self.loads[-1]

    def start_load(self, **options):
        self.loads.append(subprocess.Popen(self.load_command(**options), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
        return self.loads[-1]

    def load(self, target=None, timeout=240, **options):
        target = target or self.b
        cpu, start = sum(r.cpu() for r in self.replicas), time.monotonic()
        process = self.start_load(consume_from=target.host, **options)
        out, err = process.communicate(timeout=timeout)
        if process.returncode:
            raise RuntimeError(f"load {options} exited with {process.returncode}\n{out}{err}")
        result = json.loads(out)
        result["cores"] = round((sum(r.cpu() for r in self.replicas) - cpu) / (time.monotonic() - start), 2)
        result["rss_mb"] = target.rss_mb()
        return result


def running(*markers):
    """The command lines of all processes that contain one of the markers."""
    found = []
    for path in Path("/proc").glob("[0-9]*/cmdline"):
        try:
            command = path.read_bytes().replace(b"\0", b" ").decode(errors="replace").strip()
        except OSError:
            continue
        if int(path.parent.name) != os.getpid() and any(marker in command for marker in markers):
            found.append(f"{path.parent.name}: {command[:200]}")
    return found


def busy_cores(seconds=2):
    def used():
        values = [int(x) for x in Path("/proc/stat").read_text().splitlines()[0].split()[1:9]]
        return sum(values) - values[3] - values[4]
    before = used()
    time.sleep(seconds)
    return (used() - before) / os.sysconf("SC_CLK_TCK") / seconds


def build_chat():
    source, binary = Path(__file__).with_name("chat.cpp"), ROOT / "tmp/kafka-broker/chat"
    if not binary.exists() or binary.stat().st_mtime < source.stat().st_mtime:
        subprocess.run(["clang++", "-std=c++20", "-O2", "-march=native", "-pthread", str(source), "-o", str(binary)], check=True)


def build_load():
    source, binary = Path(__file__).with_name("load.cpp"), ROOT / "tmp/kafka-broker/load"
    if not binary.exists() or binary.stat().st_mtime < source.stat().st_mtime:
        binary.parent.mkdir(parents=True, exist_ok=True)
        lz4, objects = ROOT / "contrib/lz4/lib", []
        for name in ("lz4", "lz4hc", "lz4frame", "xxhash"):
            objects.append(str(binary.with_name(name + ".o")))
            subprocess.run(["clang", "-O3", "-c", str(lz4 / f"{name}.c"), "-o", objects[-1]], check=True)
        subprocess.run(["clang++", "-std=c++20", "-O3", "-march=native", "-pthread", f"-I{lz4}", str(source), *objects, "-lzstd", "-o", str(binary)], check=True)
