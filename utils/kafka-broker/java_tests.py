"""Runs tests of Apache Kafka, unmodified and with its newest Java client, against a local cluster.

    java_tests.py --binary build/programs/clickhouse
    java_tests.py --binary build/programs/clickhouse --tests consumer.PlaintextConsumerTest

`java_tests/tests.txt` has those that fit. The others need the `consumer` group protocol, transactions, topics made by clients, or the inside
of a Kafka broker. With `--tests` any class can be tried. The adapter in `java_tests/` differs from a Kafka cluster in three points:
- offsets are counted from 0 without gaps, see `Dense.java`,
- every test has its own consumer groups,
- the servers restart to get a new topic.

Needs `clojure` (to find the packages), `git` and a JDK. The first run downloads everything.
"""
import argparse
import os
import re
import subprocess
import sys
import threading
import time
import xml.etree.ElementTree as ElementTree
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import cluster

PROJECT = Path(__file__).resolve().with_name("java_tests")
RESULTS = cluster.ROOT / "tmp/kafka_java_tests"
VERSION, PACKAGE = "4.4.0", "org.apache.kafka.clients"
SOURCES = ["clients/clients-integration-tests/src/test/java", "clients/src/testFixtures/java", "server-common/src/testFixtures/java"]


class Control:
    """What the adapter asks for."""

    def __init__(self, c, first_topics):
        self.c, self.first_topics, self.topics = c, first_topics, {}

    def configure(self):
        def one(replica):
            text = replica.config.read_text()
            text = re.sub("<topics>.*?</topics>", f"<topics>{','.join(self.topics)}</topics>", text)
            text = re.sub("<partitions>.*?</partitions>", f"<partitions>{max(self.topics.values())}</partitions>", text)
            replica.stop(kill=True)
            replica.config.write_text(text)
            replica.start()
        with ThreadPoolExecutor(len(self.c.replicas)) as pool:
            list(pool.map(one, self.c.replicas))
        # Some tests do not repeat a failed send.
        deadline = time.monotonic() + 30
        while any(r.query("SELECT sum(active_replicas) FROM system.replicas WHERE NOT is_readonly") != str(len(self.c.replicas)) for r in self.c.replicas):
            assert time.monotonic() < deadline, "The replicas are not active"
            time.sleep(0.05)

    def alive(self):
        return [r for r in self.c.replicas if r.process.poll() is None]

    def reset(self):
        self.topics.clear()
        for replica in self.c.replicas:
            if replica.process.poll() is not None:
                replica.start()
        self.c.a.query("TRUNCATE TABLE kafka_log SETTINGS alter_sync = 2")
        if self.first_topics:
            self.topics.update(dict.fromkeys(self.first_topics, 1))
            self.configure()

    def topic(self, name, partitions):
        if self.topics.get(name) != int(partitions):
            self.topics[name] = int(partitions)
            self.configure()

    def offsets(self, topic, partition):
        replica = self.alive()[0]
        replica.query("SYSTEM SYNC REPLICA kafka_log LIGHTWEIGHT")
        return replica.query(f"SELECT arrayStringConcat(arraySort(groupArray({cluster.OFFSET})), ',') FROM kafka_log "
                             f"WHERE topic = '{topic}' AND partition_id = {int(partition)}")

    def stop(self, broker):
        self.c.replicas[int(broker) - 1].stop()

    def start(self, broker):
        self.c.replicas[int(broker) - 1].start()


def serve(control):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            try:
                action, *arguments = self.path.strip("/").split("/")
                assert action in ("reset", "topic", "offsets", "stop", "start"), self.path
                status, answer = 200, getattr(control, action)(*arguments) or ""
            except Exception as error:
                status, answer = 500, repr(error)
            self.send_response(status)
            self.end_headers()
            self.wfile.write(answer.encode())

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{server.server_port}"


def build(names):
    """Returns the class path."""
    source = RESULTS / f"kafka-{VERSION}"
    if not source.exists():
        subprocess.run(["git", "clone", "-q", "--depth", "1", "--branch", VERSION, "--filter=blob:none", "--sparse", "-c", "advice.detachedHead=false", "https://github.com/apache/kafka.git", source], check=True)
        subprocess.run(["git", "-C", source, "sparse-checkout", "set", *SOURCES], check=True)
    packages = subprocess.run(["clojure", "-Spath"], cwd=PROJECT, check=True, capture_output=True, text=True).stdout.strip()
    classes = RESULTS / "classes"
    services = classes / "META-INF/services"
    services.mkdir(parents=True, exist_ok=True)
    (services / "org.junit.jupiter.api.extension.Extension").write_text("kafkahouse.KafkaHouseExtension\n")
    tests = {source / SOURCES[0] / PACKAGE.replace(".", "/") / (name.replace(".", "/") + ".java") for name in names}
    subprocess.run(["javac", "-nowarn", "-proc:none", "-d", classes, "-cp", packages, "-sourcepath", ":".join(str(source / x) for x in SOURCES),
                    *PROJECT.glob("*.java"), *tests], check=True)
    return f"{classes}:{packages}"


def run(binary, class_path, compression, number, name, methods):
    reports = RESULTS / f"reports/{number}"
    with cluster.Cluster(binary, subnet=number, replicas=3, endpoint=f"<compression>{compression}</compression>") as c:
        first_topics = []
        if name.endswith(("PlaintextConsumerTest", "PlaintextConsumerCallbackTest")):
            first_topics = ["topic"]  # The tests of these classes expect that the first use of a topic creates it.
        elif name.endswith("ProducerCompressionTest"):
            first_topics = [f"topic_{x}" for x in ("none", "gzip", "snappy", "lz4", "zstd")]  # One restart instead of five.
        control = serve(Control(c, first_topics))
        environment = {**os.environ, "CONTROL": control, "COMPRESSION": compression, "BOOTSTRAP": ",".join(f"{r.host}:{cluster.KAFKA}" for r in c.replicas)}
        prefix = "--config=junit.jupiter."
        selected = [f"--select-method={PACKAGE}.{name}#{m}" for m in methods] or [f"--select-class={PACKAGE}.{name}"]
        with open(RESULTS / f"{number}.log", "w") as log:
            subprocess.run(["java", "-Xmx2g", "-cp", class_path, "org.junit.platform.console.ConsoleLauncher", "execute", "--disable-banner", "--details=none", *selected,
                            f"{prefix}extensions.autodetection.enabled=true", f"{prefix}extensions.autodetection.exclude=org.apache.kafka.*", f"--reports-dir={reports}"],
                           cwd=RESULTS, env=environment, stdout=log, stderr=log)
    results = {}
    for file in reports.glob("*.xml"):
        for test in ElementTree.parse(file).iter("testcase"):
            bad = next((x for x in test if x.tag in ("failure", "error")), None)
            results[f"{name} {test.get('name').split('(')[0]}"] = None if bad is None else (bad.get("message") or bad.get("type") or "").split("\n")[0][:200]
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--tests", help="a class such as consumer.PlaintextConsumerTest, instead of those that fit")
    parser.add_argument("--jobs", type=int, default=6)
    parser.add_argument("--subnet", type=int, default=100, help="the first one, 127.0.<subnet>.x")
    parser.add_argument("--compression", default="none", help="of the servers, and of the producers that do not set it themselves")
    arguments = parser.parse_args()
    binary = str(Path(arguments.binary).resolve())
    listed = [] if arguments.tests else [line.split() for line in (PROJECT / "tests.txt").read_text().splitlines()]
    if arguments.compression != "none":
        # Their large record is all zeros. It is not large anymore then.
        listed = [x for x in listed if not x[1].endswith("IfLargeRecordNotFirst")]
    names = sorted({name for name, _ in listed}) or [arguments.tests]
    class_path = build(names)
    # `ClusterInstance` is a parameter of the methods in some classes.
    shards = [(arguments.tests, [])]
    if listed:
        shards = []
        for name in names:
            methods = [m for n, m in listed if n == name]
            if name.startswith("producer."):
                methods = [f"{m}(org.apache.kafka.common.test.ClusterInstance)" for m in methods]
            shards += [(name, methods[i:i + 10]) for i in range(0, len(methods), 10)]
    for number in range(len(shards)):
        subprocess.run(["rm", "-rf", RESULTS / f"reports/{arguments.subnet + number}"], check=True)
    results = {}
    with ThreadPoolExecutor(arguments.jobs) as pool:
        for result in pool.map(lambda x: run(binary, class_path, arguments.compression, arguments.subnet + x[0], *x[1]), enumerate(shards)):
            results.update(result)
    failed = {k: v for k, v in results.items() if v is not None} | {f"{n} {m}": "did not run" for n, m in listed if f"{n} {m}" not in results}
    for name, message in sorted(failed.items()):
        print(f"{name}: {message}")
    print(f"{len(results) - sum(v is not None for v in results.values())} passed, {len(failed)} failed")
    sys.exit(bool(failed))


if __name__ == "__main__":
    main()
