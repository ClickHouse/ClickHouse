from abc import abstractmethod
import json
import math
import os
import pathlib
import random
import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

from environment import set_environment_variables
from properties import (
    KAFKA_INTERNAL_PORT,
    NATS_INTERNAL_PORT,
    RABBITMQ_INTERNAL_PORT,
    RABBITMQ_PASSWORD,
    RABBITMQ_USER,
    STREAMING_NAMED_COLLECTIONS,
    KEEPER_SESSION_EXPIRE_SLEEP_SECONDS,
    MONGO_INTERNAL_PORT,
    NGINX_INTERNAL_PORT,
    REDIS_INTERNAL_PORT,
    SERVER_SETTLE_SLEEP_SECONDS,
    SERVER_START_WAIT_SECONDS,
    SERVER_STOP_WAIT_SECONDS,
)
from tests.integration.helpers.client import CommandRequest
from tests.integration.helpers.cluster import ClickHouseInstance
from tests.integration.helpers.config_cluster import (
    pg_pass,
    mysql_pass,
    mongo_pass,
    nats_user,
    nats_pass,
)

# A restart of `node0` takes the load generator's connection down, so its reconnect budget
# outlasts a whole restart (stop, binary swap, start), or it reports the deliberate downtime as
# a lost server. A server that died for real is still reported at once: `dolor.py` notices the
# missing process within a second and kills the generator itself.
BUZZHOUSE_RECONNECT_SLEEP_SECONDS = 3
# `Client::tryToReconnect` tries at once and sleeps only between attempts, hence the extra one.
BUZZHOUSE_RECONNECT_ATTEMPTS = 1 + math.ceil(
    (
        SERVER_STOP_WAIT_SECONDS
        + SERVER_SETTLE_SLEEP_SECONDS
        + KEEPER_SESSION_EXPIRE_SLEEP_SECONDS
        + SERVER_START_WAIT_SECONDS
    )
    / BUZZHOUSE_RECONNECT_SLEEP_SECONDS
)


class Generator:
    # Display name used in log messages; lacasadeldolor_job.py greps for
    # "<name> exited with code", so keep the two in sync.
    name = "Load generator"

    def __init__(self):
        pass

    @abstractmethod
    def get_run_cmd(self, server: ClickHouseInstance) -> list[str]:
        pass

    @abstractmethod
    def validate_exit_code(self, exit_code: int) -> bool:
        pass

    def run_generator(self, server: ClickHouseInstance, logger, args) -> CommandRequest:
        return CommandRequest(
            self.get_run_cmd(server),
            stdin="",
            timeout=None,
            ignore_error=True,
            parse=False,
            stdout_file_path=sys.stdout,
            stderr_file_path=sys.stderr,
            env=set_environment_variables(logger, args, "generator"),
            # The generator runs the tested binary as a client, and a relative `kernel.core_pattern`
            # writes its core to the working directory, which the job collects `core.*` from.
            cwd=args.tmp_files_dir,
        )


class BuzzHouseGenerator(Generator):
    name = "BuzzHouse"

    def __init__(self, args, cluster, catalog_server, server_settings):
        super().__init__()
        self.binary: pathlib.Path = args.client_binary

        if server_settings is None:
            root = ET.Element("clickhouse")
        else:
            tree = ET.parse(server_settings)
            root = tree.getroot()
            if root.tag != "clickhouse":
                raise Exception("<clickhouse> element not found")

        # Load configuration
        buzz_config = {}
        if args.client_config is not None:
            with open(args.client_config, "r") as file1:
                buzz_config = json.load(file1)

        buzz_config["seed"] = random.randint(1, 18446744073709551615)

        # Outlast a deliberate restart of the server the generator is attached to
        buzz_config["max_reconnection_attempts"] = BUZZHOUSE_RECONNECT_ATTEMPTS
        buzz_config["time_to_sleep_between_reconnects"] = (
            BUZZHOUSE_RECONNECT_SLEEP_SECONDS * 1000
        )

        # Set paths
        buzz_config["client_file_path"] = (
            f"{Path(cluster.instances_dir) / 'node0' / 'database' / 'user_files'}"
        )
        buzz_config["server_file_path"] = "/var/lib/clickhouse/user_files"
        # Set available servers
        for entry in [
            ("remote_servers", "9000"),
            ("remote_secure_servers", "9440"),
            ("http_servers", "8123"),
            ("https_servers", "8443"),
        ]:
            buzz_config[entry[0]] = [
                f"{val.hostname}:{entry[1]}" for val in cluster.instances.values()
            ]
        if args.with_arrowflight:
            buzz_config["arrow_flight_servers"] = ["arrowflight1:5005"]
        # Add external integrations credentials
        if args.with_minio:
            buzz_config["minio"] = {
                "database": cluster.minio_bucket,
                "server_hostname": cluster.minio_host,
                "client_hostname": cluster.minio_ip,
                "port": cluster.minio_port,
                "user": "minio",
                "password": cluster.minio_access_key,
                "secret": cluster.minio_secret_key,
                "named_collection": "s3",
            }
        if args.with_postgresql:
            buzz_config["postgresql"] = {
                "query_log_file": os.path.join(args.tmp_files_dir, "postgresql.sql"),
                "database": "test",
                "server_hostname": cluster.postgres_ip,
                "client_hostname": cluster.postgres_ip,
                "port": cluster.postgres_port,
                "user": "postgres",
                "password": pg_pass,
                "named_collection": "postgres_remote",
            }
        if args.with_mysql:
            buzz_config["mysql"] = {
                "query_log_file": os.path.join(args.tmp_files_dir, "mysql.sql"),
                "database": "test",
                "server_hostname": cluster.mysql8_ip,
                "client_hostname": cluster.mysql8_ip,
                "port": cluster.mysql8_port,
                "user": "root",
                "password": mysql_pass,
                "named_collection": "mysql_remote",
            }
        if args.with_sqlite:
            buzz_config["sqlite"] = {
                "query_log_file": os.path.join(args.tmp_files_dir, "sqlite.sql")
            }
        if args.with_mongodb:
            import urllib

            buzz_config["mongodb"] = {
                "query_log_file": os.path.join(args.tmp_files_dir, "mongodb.doc"),
                "database": "test",
                "server_hostname": cluster.mongo_host,
                "client_hostname": cluster.get_instance_ip(cluster.mongo_host),
                "port": MONGO_INTERNAL_PORT,
                "user": "root",
                "password": urllib.parse.quote_plus(mongo_pass),
                "named_collection": "mongo_remote",
            }
        if args.with_redis:
            buzz_config["redis"] = {
                "server_hostname": cluster.redis_host,
                "port": REDIS_INTERNAL_PORT,
                "user": "",
                "password": "clickhouse",
            }
        if args.with_nginx:
            buzz_config["http"] = {
                "server_hostname": cluster.nginx_host,
                "port": NGINX_INTERNAL_PORT,
            }
        if args.with_azurite:
            buzz_config["azurite"] = {
                "server_hostname": cluster.env_variables["AZURITE_STORAGE_ACCOUNT_URL"],
                "database": cluster.env_variables[
                    "AZURITE_CONNECTION_STRING"
                ],  # it's hacking a little
                "container": cluster.azure_container_name,
                "user": cluster.azurite_account,
                "password": cluster.azurite_key,
                "named_collection": "azure",
            }
        if args.add_keeper_map_prefix:
            buzz_config["keeper_map_path_prefix"] = "/keeper_map_tables"
        # Set SMT disk only when property.py doesn't do it
        buzz_config["set_smt_disk"] = root.find("shared_merge_tree") is None
        buzz_config["has_distributed_cache"] = args.with_distributed_cache
        # BuzzHouse arms only an allowlist of fail points that throw, none sleeps, so a graceful shutdown still works
        buzz_config["enable_failpoints"] = random.randint(1, 3) == 1
        # Without Spark the dolor connection serves only the streaming tables, e.g. in CI
        buzz_config["dolor_spark_tables"] = args.with_spark
        if args.with_spark or args.with_kafka or args.with_nats or args.with_rabbitmq:
            buzz_config["dolor"] = {
                "server_hostname": catalog_server.host,
                "client_hostname": catalog_server.host,
                "port": catalog_server.port,
            }
            if args.with_spark and args.with_glue:
                buzz_config["dolor"]["glue"] = {
                    "server_hostname": "glue",
                    "region": "us-east-1",
                    "port": 3000,
                    "warehouse": "warehouse-glue",
                }
            if args.with_spark and args.with_hms:
                buzz_config["dolor"]["hive"] = {
                    "server_hostname": "hive",
                    "region": "us-east-1",
                    "port": 9083,
                    "warehouse": "warehouse-hms",
                }
            if args.with_spark and args.with_rest:
                buzz_config["dolor"]["rest"] = {
                    "server_hostname": "rest",
                    "region": "us-east-1",
                    "port": 8181,
                    "path": "/v1",
                    "warehouse": "warehouse-rest",
                }
            if args.with_spark and args.with_unity:
                buzz_config["dolor"]["unity"] = {
                    "server_hostname": "host.docker.internal",
                    "port": 8085,
                    "path": "/api/2.1/unity-catalog",
                    "warehouse": "unity",
                }
            if args.with_kafka:
                buzz_config["kafka"] = {
                    "server_hostname": cluster.kafka_host,
                    "port": KAFKA_INTERNAL_PORT,
                    "user": "",
                    "password": "",
                    "named_collection": STREAMING_NAMED_COLLECTIONS["kafka"],
                }
            if args.with_nats:
                buzz_config["nats"] = {
                    "server_hostname": cluster.nats_host,
                    "port": NATS_INTERNAL_PORT,
                    "user": nats_user,
                    "password": nats_pass,
                    "named_collection": STREAMING_NAMED_COLLECTIONS["nats"],
                }
            if args.with_rabbitmq:
                buzz_config["rabbitmq"] = {
                    "server_hostname": cluster.rabbitmq_host,
                    "port": RABBITMQ_INTERNAL_PORT,
                    "user": RABBITMQ_USER,
                    "password": RABBITMQ_PASSWORD,
                    "named_collection": STREAMING_NAMED_COLLECTIONS["rabbitmq"],
                }

        with tempfile.NamedTemporaryFile(
            dir=args.tmp_files_dir,
            mode="w",
            prefix="buzzhouse_",
            suffix=".json",
            delete=False,
        ) as temp_file:
            self.temp_name = temp_file.name
            json.dump(buzz_config, temp_file, indent=4)

    def get_run_cmd(self, server: ClickHouseInstance) -> list[str]:
        return [
            str(self.binary),
            "--client",
            "--host",
            f"{server.ip_address}",
            "--port",
            "9000",
            # The client keeps a table of about 2.4 MB for each time zone it uses, for as long as it runs, and BuzzHouse uses all
            # of the ~600 zones: about 1.4 GB of this limit is for them.
            "--max_memory_usage_in_client=2500000000",
            f"--buzz-house-config={self.temp_name}",
        ]

    def validate_exit_code(self, exit_code: int) -> bool:
        return exit_code in (-9, -15, -2, 0, 32, 130, 137, 143, 210)


class EphyraGenerator(Generator):
    """An Ephyra property-based testing harness (`tests/ephyra`) in its `chaos` mode.

    The harness drives a model-based workload against every node while `dolor.py` kills, restarts
    and upgrades the servers, and checks the properties that must survive that: acknowledged
    writes are durable, and the replicas converge to the same contents. It writes each failure to
    `<tmp_files_dir>/ephyra/findings/<signature>/`, which `lacasadeldolor_job.py` reports; the
    exit code stays 0 with findings.
    """

    name = "Ephyra"

    def __init__(self, args, servers):
        super().__init__()
        self.binary: pathlib.Path = args.ephyra_binary
        self.seed = str(random.randint(1, 2**31))
        # Stop two minutes before `dolor.py` does, so the final quiet check (all nodes up, every
        # replica synced) runs before the cluster is torn down.
        # Without `--timeout` (an `object` sentinel in `dolor.py`) the run is open-ended: one hour.
        minutes = args.timeout if isinstance(args.timeout, int) else 60
        self.seconds = str(max(60, minutes * 60 - 120))
        self.out = os.path.join(args.tmp_files_dir, "ephyra")
        # HTTP endpoints, node0 first: the harness creates its tables through it.
        self.nodes = ",".join(f"{server.ip_address}:8123" for server in servers)

    def get_run_cmd(self, server: ClickHouseInstance) -> list[str]:
        return [str(self.binary), "chaos", self.seed, self.seconds, self.out]

    def run_generator(self, server: ClickHouseInstance, logger, args) -> CommandRequest:
        env = set_environment_variables(logger, args, "generator")
        env.update({"EPHYRA_NODES": self.nodes, "EPHYRA_DATABASE": "ephyra"})
        return CommandRequest(
            self.get_run_cmd(server),
            stdin="",
            timeout=None,
            ignore_error=True,
            parse=False,
            stdout_file_path=sys.stdout,
            stderr_file_path=sys.stderr,
            env=env,
            cwd=args.tmp_files_dir,
        )

    def validate_exit_code(self, exit_code: int) -> bool:
        # 3: the server refused to create the harness's table (an unsupported engine on this
        # binary), which the job reports instead of the harness.
        return exit_code in (-9, -15, -2, 0, 3, 130, 137, 143)
