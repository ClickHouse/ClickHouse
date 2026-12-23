"""Runs the Kafka workload of Jepsen against a local cluster.

    jepsen.py --binary build/programs/clickhouse
    jepsen.py --binary build/programs/clickhouse --faults network,pause --acks 1 --time-limit 300

Every server and every Keeper has its own network namespace, so links between them can be cut. This works without root, in a user namespace.
Needs `clojure` and `java`. The first run downloads Jepsen and the Java client. `gnuplot` and `dot` are optional, they draw pictures.
Exit code 1 if Jepsen or the comparison of the replicas afterwards has found something. Results are in `tmp/jepsen/`.
"""
import argparse
import os
import random
import shutil
import signal
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import cluster

PROJECT = Path(__file__).resolve().with_name("jepsen")
RESULTS = cluster.ROOT / "tmp/jepsen"
NETWORK, HOST = "10.77.0", 100


def enter(name):
    """`ip netns exec` would need a new `/sys`, which an ordinary user cannot mount."""
    return ["nsenter", f"--net=/run/netns/{name}"]


def run(*command):
    subprocess.run(command, check=True, stdout=subprocess.DEVNULL)


class Faults:
    """Each one returns a description. `stop` ends all of them."""

    def __init__(self, c):
        self.c, self.lock, self.undo = c, threading.Lock(), []

    def signal(self, processes):
        for p in processes:
            p.signal(signal.SIGSTOP)
            self.undo.append(lambda p=p: p.signal(signal.SIGCONT))
        return " ".join(p.name for p in processes)

    def stop_processes(self, processes):
        for p in processes:
            p.stop(kill=True)
            self.undo.append(p.start)
        return " ".join(p.name for p in processes)

    def some_replicas(self):
        return random.sample(self.c.replicas, random.choice([1, 1, 2, len(self.c.replicas)]))

    def some_keeper(self):
        return [random.choice([self.c.keeper_leader() or self.c.keepers[0], random.choice(self.c.keepers)])]

    def kill(self):
        return self.stop_processes(self.some_replicas())

    def pause(self):
        return self.signal(self.some_replicas())

    def keeper_kill(self):
        return self.stop_processes(self.some_keeper())

    def keeper_pause(self):
        return self.signal(self.some_keeper())

    def network(self):
        """Clients reach all servers."""
        c = self.c
        replica = random.choice(c.replicas)
        others = [r for r in c.replicas if r is not replica]
        kind, left, right = random.choice([
            ("replica-from-replicas", [replica], others),
            ("replica-from-keepers", [replica], c.keepers),
            ("replica-from-all", [replica], others + c.keepers),
            ("replicas-from-each-other", c.replicas, c.replicas),
            ("replica-from-one-keeper", [replica], self.some_keeper()),
            ("keeper", *(lambda k: ([k], [x for x in c.keepers if x is not k] + c.replicas))(self.some_keeper()[0])),
        ])
        for x in left:
            for y in right:
                if x is not y:
                    for at, source in ((x, y), (y, x)):
                        rule = [*enter(at.name), "iptables", "-w", "{}", "INPUT", "-s", source.host, "-j", "DROP"]
                        run(*(w.format("-A") for w in rule))
                        self.undo.append(lambda rule=rule: run(*(w.format("-D") for w in rule)))
        return f"{kind}: {' '.join(x.name for x in left)} | {' '.join(y.name for y in right)}"

    def day(self):
        return str(self.c.start_day(1))

    def lose_record(self):
        """The servers must forget it too."""
        c = self.c
        name = c.a.query("SELECT value FROM kafka_log ORDER BY rand() LIMIT 1 FORMAT Values")
        c.a.query(f"DELETE FROM kafka_log WHERE value IN {name}", mutations_sync=2)
        for replica in c.replicas:
            replica.restart()
        return "a record"

    def repeat_record(self):
        self.c.a.query("INSERT INTO kafka_log SELECT * FROM kafka_log ORDER BY rand() LIMIT 1")
        return "a record"

    def start(self, name):
        with self.lock:
            try:
                return f"{name} {getattr(self, name)()}"
            except Exception as error:  # For example no Keeper leader. It is in the history.
                return f"failed-{name} {error!r}"

    def stop(self):
        with self.lock:
            while self.undo:
                self.undo.pop()()
        return "all"


NAMES = ["kill", "pause", "keeper_kill", "keeper_pause", "network", "day"]
# Negative controls: Jepsen has to report them.
CONTROLS = ["lose_record", "repeat_record"]


def serve(faults):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            try:
                action, _, name = self.path.strip("/").partition("/")
                assert action == "stop" or name in NAMES + CONTROLS, self.path
                status, answer = 200, faults.stop() if action == "stop" else faults.start(name)
            except Exception as error:
                status, answer = 500, repr(error)
            self.send_response(status)
            self.end_headers()
            self.wfile.write(answer.encode())

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer((f"{NETWORK}.{HOST}", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://{NETWORK}.{HOST}:{server.server_port}"


def create_network(names):
    run("ip", "link", "set", "lo", "up")
    run("mount", "-t", "tmpfs", "none", "/run")
    run("ip", "link", "add", "bridge", "type", "bridge")
    run("ip", "address", "add", f"{NETWORK}.{HOST}/24", "dev", "bridge")
    run("ip", "link", "set", "bridge", "up")
    for name, address in names.items():
        run("ip", "netns", "add", name)
        run("ip", "link", "add", f"v-{name}", "type", "veth", "peer", "name", "eth0", "netns", name)
        run("ip", "link", "set", f"v-{name}", "master", "bridge", "up")
        for command in (["address", "add", f"{NETWORK}.{address}/24", "dev", "eth0"], ["link", "set", "eth0", "up"], ["link", "set", "lo", "up"]):
            run(*enter(name), "ip", *command)


def compare_replicas(c):
    c.sync()
    contents = {r.query(f"SELECT count(), uniqExact({cluster.OFFSET}, topic, partition_id), sum(cityHash64({cluster.OFFSET}, topic, partition_id, value)) FROM kafka_log")
                for r in c.replicas}
    count, positions, _ = next(iter(contents)).split()
    assert len(contents) == 1 and count == positions, f"The replicas differ, or records share an offset: {contents}"
    logs = [line for p in c.replicas + c.keepers for line in p.log.read_text(errors="replace").splitlines()
            if any(x in line for x in ("LOGICAL_ERROR", "<Fatal>", "Sanitizer"))]
    assert not logs, f"{len(logs)} errors in the logs: {logs[0][:1000]}"
    return f"The {len(c.replicas)} replicas have the same {count} records"


def inside(arguments):
    names = {f"replica{i}": i for i in range(1, 4)} | {f"keeper{i}": 10 + i for i in range(1, 4)}
    create_network(names)
    # Without them there are no pictures, but the check itself must not fail.
    for name in ("gnuplot", "dot"):
        if not shutil.which(name):
            stub = RESULTS / "bin" / name
            stub.parent.mkdir(parents=True, exist_ok=True)
            stub.write_text("#!/bin/sh\ncat >/dev/null\n")
            stub.chmod(0o755)
    os.environ["PATH"] += f":{RESULTS / 'bin'}"
    with cluster.Cluster(arguments.binary, network=NETWORK, enter=enter, replicas=3, partitions=1024,
                         session_timeout_ms=5000) as c:
        c.keep = True
        faults = Faults(c)
        nodes = " ".join(f'"{r.host}"' for r in c.replicas)
        options = (f'{{:nodes [{nodes}] :port {cluster.KAFKA} :control "{serve(faults)}" :acks "{arguments.acks}" :concurrency {arguments.concurrency} '
                   f':rate {arguments.rate} :groups {arguments.groups} :time-limit {arguments.time_limit} :faults [{" ".join(f"{chr(34)}{x}{chr(34)}" for x in arguments.faults)}]}}')
        code = subprocess.run(["java", "-Xmx8g", "-Djava.awt.headless=true", "-cp", os.environ["JEPSEN_CLASSPATH"], "clojure.main", "-m", "kafkahouse.jepsen", options],
                              cwd=RESULTS).returncode
        faults.stop()
        print(compare_replicas(c))
        c.keep = bool(code)
        if code:
            print(f"Logs of the servers: {c.scratch}")
    return code


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--faults", type=lambda x: x.split(",") if x else [], default=NAMES, help=f"default: {','.join(NAMES)}")
    parser.add_argument("--acks", choices=["1", "all"], default="all", help="`all` also makes producers idempotent")
    parser.add_argument("--time-limit", type=int, default=60)
    parser.add_argument("--groups", type=int, default=0, help="consumers share the partitions in this many consumer groups, and do not choose them")
    parser.add_argument("--rate", type=int, default=200, help="operations per second")
    parser.add_argument("--concurrency", type=int, default=24)
    arguments = parser.parse_args()
    assert set(arguments.faults) <= set(NAMES + CONTROLS), f"Known faults: {NAMES}, and to see that errors are found: {CONTROLS}"
    arguments.binary = str(Path(arguments.binary).resolve())
    if "JEPSEN_CLASSPATH" in os.environ:
        sys.exit(inside(arguments))
    RESULTS.mkdir(parents=True, exist_ok=True)
    classpath = subprocess.run(["clojure", "-Spath"], cwd=PROJECT, check=True, capture_output=True, text=True).stdout.strip()
    classpath = ":".join(str(PROJECT / x) for x in classpath.split(":"))
    os.execvpe("unshare", ["unshare", "--map-root-user", "--net", "--mount", sys.executable, *sys.argv], {**os.environ, "JEPSEN_CLASSPATH": classpath})


if __name__ == "__main__":
    main()
