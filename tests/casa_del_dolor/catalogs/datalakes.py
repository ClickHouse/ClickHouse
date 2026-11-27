import logging
import os
import random
import shutil
import socket
import subprocess
import time
import threading

from pathlib import Path
from tests.integration.helpers.client import Client, QueryRuntimeException
from pyiceberg.catalog import load_catalog
from .streamingtest import (
    FileLogHandler,
    KafkaHandler,
    NATSHandler,
    ObjectQueueHandler,
    RabbitMQHandler,
)
from .filetables import FileHandler
from .laketables import (
    TableStorage,
    LakeFormat,
    LakeCatalogs,
    SparkTable,
    quote_ch_table_path,
)
from .tablegenerator import LakeTableGenerator, sample_from_dict, true_false_lambda
from .datagenerator import LakeDataGenerator
from .tablecheck import SparkAndClickHouseCheck

from utils.backgroundworker import BackgroundWorker

"""
┌─────────────────┬────────────────┬──────────────────────────────────────┐
│ Catalog Type    │ Mixed Support  │ How It Works                         │
├─────────────────┼────────────────┼──────────────────────────────────────┤
│ Hive Metastore  │ ✅ YES         │ Native support for multiple formats  │
│ AWS Glue        │ ✅ YES         │ Stores format in table metadata      │
│ Unity Catalog   │ ✅ YES         │ Designed for multi-format support    │
│ Hadoop (Iceberg)│ ❌ NO          │ Iceberg-specific catalog             │
│ Nessie          │ ⚠️  PARTIAL    │ Primarily Iceberg, Delta via Hive    │
│ REST (Iceberg)  │ ❌ NO          │ Iceberg-specific catalog             │
│ Delta Catalog   │ ❌ NO          │ Delta-specific catalog               │
└─────────────────┴────────────────┴──────────────────────────────────────┘
┌─────────────────┬────────────────┬─────────────────────────────────────────┐
│ Catalog Type    │ Can Create?    │ What You Can Actually Do                │
├─────────────────┼────────────────┼─────────────────────────────────────────┤
│ Hadoop          │ ✅ YES         │ Create by configuring in SparkSession   │
│ Hive Metastore  │ ⚠️  PARTIAL    │ Can initialize schema, not the service  │
│ AWS Glue        │ ❌ NO          │ Must exist in AWS first                 │
│ REST            │ ❌ NO          │ Requires running REST server            │
│ Nessie          │ ❌ NO          │ Requires running Nessie server          │
│ Unity (DBR)     │ ✅ YES*        │ Can create via SQL in Databricks        │
│ In-Memory       │ ✅ YES         │ Create temporary catalog in session     │
└─────────────────┴────────────────┴─────────────────────────────────────────┘
"""


def get_local_base_path(catalog_name: str) -> str:
    return f"/var/lib/clickhouse/user_files/lakehouses/{catalog_name}"


def get_warehouse_uri(cluster, catalog_name: str, storage: TableStorage) -> str:
    """The `spark.sql.warehouse.dir` a session for this catalog and storage is given."""
    if storage == TableStorage.S3:
        return f"s3a://{cluster.minio_bucket}/{catalog_name}"
    if storage == TableStorage.Azure:
        return (
            f"wasb://{cluster.azure_container_name}@{cluster.azurite_account}"
            f".blob.core.windows.net/{catalog_name}"
        )
    return f"file://{get_local_base_path(catalog_name)}"


spark_properties = {
    "spark.databricks.delta.checkLatestSchemaOnRead": true_false_lambda,
    "spark.databricks.delta.merge.optimizeInsertOnlyMerge.enabled": true_false_lambda,
    "spark.databricks.delta.metricsCollection.enabled": true_false_lambda,
    "spark.databricks.delta.optimize.maxFileSize": lambda: random.choice(
        ["134217728", "268435456", "1073741824"]
    ),
    # "spark.databricks.delta.optimize.minFileSize" : lambda: random.choice(["10485760", "20971520", "104857600"]),
    "spark.databricks.delta.optimize.repartition.enabled": true_false_lambda,
    "spark.databricks.delta.properties.defaults.autoOptimize.autoCompact": true_false_lambda,
    "spark.databricks.delta.properties.defaults.autoOptimize.optimizeWrite": true_false_lambda,
    "spark.databricks.delta.schema.autoMerge.enabled": true_false_lambda,
    "spark.databricks.delta.stalenessLimit": lambda: random.choice(
        ["1h", "6h", "12h", "24h"]
    ),
    "spark.databricks.delta.vacuum.parallelDelete.enabled": true_false_lambda,
    "spark.sql.adaptive.coalescePartitions.enabled": true_false_lambda,
    "spark.sql.adaptive.localShuffleReader.enabled": true_false_lambda,
    "spark.sql.adaptive.skewJoin.enabled": true_false_lambda,
    "spark.sql.ansi.enabled": true_false_lambda,
    "spark.sql.autoBroadcastJoinThreshold": lambda: random.choice(
        ["-1", "1MB", "10MB", "48MB"]
    ),
    "spark.sql.caseSensitive": true_false_lambda,
    "spark.sql.codegen.fallback": true_false_lambda,
    "spark.sql.codegen.wholeStage": true_false_lambda,
    "spark.sql.execution.sortBeforeRepartition": true_false_lambda,
    "spark.sql.iceberg.check-committer-thread": true_false_lambda,
    "spark.sql.iceberg.compress-metadata": true_false_lambda,
    "spark.sql.iceberg.handle-timestamp-without-timezone": true_false_lambda,
    "spark.sql.iceberg.merge-on-read.enabled": true_false_lambda,
    "spark.sql.iceberg.planning.locality.enabled": true_false_lambda,
    "spark.sql.iceberg.planning.max-table-cache-size": lambda: random.choice(
        ["10", "50", "100"]
    ),
    "spark.sql.iceberg.use-native-partition-data": true_false_lambda,
    "spark.sql.iceberg.vectorization.enabled": true_false_lambda,
    "spark.sql.iceberg.write.distribution.mode": lambda: random.choice(
        ["none", "hash", "range"]
    ),
    "spark.sql.iceberg.write.fanout.enabled": true_false_lambda,
    "spark.sql.inMemoryColumnarStorage.batchSize": lambda: random.choice(
        ["10", "100", "1000"]
    ),
    "spark.sql.inMemoryColumnarStorage.compressed": true_false_lambda,
    "spark.sql.join.preferSortMergeJoin": true_false_lambda,
    "spark.sql.jsonGenerator.ignoreNullFields": true_false_lambda,
    "spark.sql.orc.compression.codec": lambda: random.choice(
        ["snappy", "zlib", "zstd", "uncompressed"]
    ),
    "spark.sql.orc.enableVectorizedReader": true_false_lambda,
    "spark.sql.orc.filterPushdown": true_false_lambda,
    "spark.sql.orc.impl": lambda: random.choice(["native", "hive"]),
    "spark.sql.parquet.compression.codec": lambda: random.choice(
        ["uncompressed", "snappy", "gzip", "zstd"]
    ),
    "spark.sql.parquet.enableDictionary": true_false_lambda,
    "spark.sql.parquet.enableVectorizedReader": true_false_lambda,
    "spark.sql.parquet.filterPushdown": true_false_lambda,
    "spark.sql.parquet.mergeSchema": true_false_lambda,
    "spark.sql.parquet.outputTimestampType": lambda: random.choice(
        ["INT96", "TIMESTAMP_MICROS", "TIMESTAMP_MILLIS"]
    ),
    "spark.sql.parquet.writeLegacyFormat": true_false_lambda,
    # "spark.sql.shuffle.partitions": lambda: random.choice( don't set this too low
    #    ["8", "16", "32", "64", "200", "400"]
    # ),
    "spark.sql.sources.partitionOverwriteMode": lambda: random.choice(
        ["static", "dynamic"]
    ),
    "spark.sql.statistics.autogather": true_false_lambda,
}


def wait_for_port(host, port, timeout=90):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        try:
            with socket.create_connection((host, port), 1):
                return True
        except OSError:
            time.sleep(0.5)
    return False


class DolorCatalog:

    def __init__(
        self,
        _catalog_name: str,
        _catalog_type: LakeCatalogs,
        _catalog_impl,
    ):
        self.catalog_name = _catalog_name
        self.catalog_type = _catalog_type
        self.catalog_impl = _catalog_impl
        self.spark_tables: dict[str, SparkTable] = {}


class SparkHandler:
    # Engines whose tables a broker, an object storage or a file handler feeds, keyed in `streaming_handlers`
    STREAMING_ENGINES = ("kafka", "nats", "rabbitmq", "s3queue", "azurequeue", "filelog")

    def __init__(self, cluster, with_unity: bool, env: dict[str, str]):
        self.logger = logging.getLogger(__name__)
        self.catalogs_lock = threading.Lock()
        # Guards the whole lifetime of a Spark session (create -> use -> stop), not
        # just creation: `getOrCreate` returns the JVM's active session if one
        # exists (ignoring new context-level configs), so two concurrent operations
        # would share a context and `stop()` it under each other. Re-entrant so
        # holders can call get_spark, which acquires it too
        self.spark_lock = threading.RLock()
        self.uc_server = None
        self.catalogs = {}
        self.uc_server_dir = None
        if with_unity is not None:
            self.uc_server_dir = with_unity
            self.uc_server_run_dir = Path(cluster.instances_dir) / "ucserver"

        self.spark_log_dir = Path(cluster.instances_dir) / "spark"
        self.spark_log_config = Path(cluster.instances_dir) / "log4j2.properties"
        self.spark_query_logger = self.spark_log_dir / "query.log"
        self.derby_logger = self.spark_log_dir / "derby.log"
        self.metastore_db = self.spark_log_dir / "metastore_db"
        # Disk-backed scratch space for Spark instead of the default RAM-backed
        # /tmp tmpfs (see `spark.local.dir` in get_spark). Remove leftovers from a
        # previous run first: this process has no Spark sessions yet
        self.spark_local_dir = self.spark_log_dir / "local"
        shutil.rmtree(self.spark_local_dir, ignore_errors=True)
        self.spark_local_dir.mkdir(parents=True, exist_ok=True)
        self.data_generator = LakeDataGenerator(self.spark_query_logger)
        self.table_check = SparkAndClickHouseCheck()
        self.file_handler = FileHandler(self)
        self.env = env
        spark_log = f"""
# ----- log4j2.properties -----
status = error
name = SparkLog

# Where to store logs (change as needed; use an absolute path on clusters)
property.log.dir = {self.spark_log_dir}
property.app.name = ${{sys:spark.app.name:-spark-app}}

appender.console.type = Console
appender.console.name = console
appender.console.target = SYSTEM_ERR
appender.console.layout.type = PatternLayout
appender.console.layout.pattern = %d{{yy/MM/dd HH:mm:ss}} %p %c{{1}}: %m%n

appender.file.type = RollingFile
appender.file.name = file
appender.file.fileName = ${{log.dir}}/${{app.name}}-driver.log
appender.file.filePattern = ${{log.dir}}/${{app.name}}-driver-%d{{yyyy-MM-dd}}-%i.log.gz
appender.file.layout.type = PatternLayout
appender.file.layout.pattern = %d{{ISO8601}} %-5p %c{{1}}:%L - %m%n
appender.file.policies.type = Policies
appender.file.policies.time.type = TimeBasedTriggeringPolicy
appender.file.policies.time.interval = 1
appender.file.policies.time.modulate = true
appender.file.policies.size.type = SizeBasedTriggeringPolicy
appender.file.policies.size.size = 100MB
appender.file.strategy.type = DefaultRolloverStrategy
appender.file.strategy.max = 30

rootLogger.level = info
rootLogger.appenderRefs = console, file
rootLogger.appenderRef.file.ref = file

# Quiet some noisy libs if you like:
logger.jetty.name = org.eclipse.jetty
logger.jetty.level = warn
"""
        with open(self.spark_log_config, "w+") as f:
            f.write(spark_log)

        # Setup background worker for later
        def my_task():
            pass

        self.worker = BackgroundWorker(my_task, interval=1)
        self.worker.start()
        # Kafka, NATS, RabbitMQ, S3Queue, AzureQueue and FileLog tables by engine name
        self.streaming_handlers = {"filelog": FileLogHandler(cluster, self)}
        if cluster.with_minio:
            self.streaming_handlers["s3queue"] = ObjectQueueHandler(cluster, self, False)
        if cluster.with_azurite:
            self.streaming_handlers["azurequeue"] = ObjectQueueHandler(cluster, self, True)
        if cluster.with_kafka:
            self.streaming_handlers["kafka"] = KafkaHandler(cluster, self)
        if cluster.with_nats:
            self.streaming_handlers["nats"] = NATSHandler(cluster, self)
        if cluster.with_rabbitmq:
            self.streaming_handlers["rabbitmq"] = RabbitMQHandler(cluster, self)

    def start_uc_server(self):
        with self.catalogs_lock:
            if self.uc_server is None:
                if self.uc_server_dir is None:
                    raise RuntimeError(
                        "with_unity argument with path to unity server dir is required"
                    )
                java = shutil.which("java")
                if not java:
                    raise RuntimeError(
                        "Java not found on PATH. Install JDK 17 and/or set JAVA_HOME."
                    )

                uc_port = 8085
                uc_server_bin = self.uc_server_dir / "bin" / "start-uc-server"
                cmd = [str(uc_server_bin), "-p", str(uc_port)]
                os.makedirs(self.uc_server_run_dir, exist_ok=True)
                # Start the server
                with open(self.uc_server_run_dir / "uc_server_bin.log", "w+") as f1:
                    with open(
                        self.uc_server_run_dir / "uc_server_bin.err.log", "w+"
                    ) as f2:
                        self.uc_server = subprocess.Popen(
                            cmd,
                            cwd=str(self.uc_server_run_dir),
                            env=os.environ.copy(),
                            stdout=f1,
                            stderr=f2,
                            text=True,
                            bufsize=1,
                        )
                self.logger.info(f"Starting UC server using pid = {self.uc_server.pid}")
                if not wait_for_port("localhost", uc_port, timeout=120):
                    raise TimeoutError(
                        f"UC server did not start on localhost:{uc_port} within timeout"
                    )
                self.logger.info(
                    f"UC server is accepting connections on http://localhost:{uc_port}"
                )

    def run_unity_cmd(self, args: list[str]):
        if self.uc_server_dir is None:
            raise RuntimeError(
                "with_unity argument with path to unity server dir is required"
            )
        cmd: list[str] = [str(self.uc_server_dir / "bin" / "uc")]
        cmd.extend(args)
        result = subprocess.run(
            cmd,
            cwd=str(self.uc_server_run_dir),
            env=os.environ.copy(),
            text=True,
            capture_output=True,
        )
        if result.returncode != 0:
            self.logger.error(
                f"UC CLI failed (exit {result.returncode}).\n"
                f"Command: {' '.join(cmd)}\n"
                f"stdout:\n{result.stdout}\n"
                f"stderr:\n{result.stderr}"
            )

    # `session.stop()` does not remove a context's `spark-<uuid>` scratch directory
    # (that only happens at JVM shutdown, and the PySpark JVM lives as long as this
    # process), so a long run leaks one jar-set copy per created session. Sessions
    # live for a single operation, so anything not modified for an hour belongs to
    # a stopped context and can be removed.
    STALE_SPARK_DIR_SECONDS = 1800

    def _cleanup_stale_spark_dirs(self):
        now = time.time()
        for entry in self.spark_local_dir.glob("spark-*"):
            try:
                if now - entry.stat().st_mtime > self.STALE_SPARK_DIR_SECONDS:
                    shutil.rmtree(entry, ignore_errors=True)
            except OSError:
                pass

    def get_spark(
        self,
        cluster,
        env,
        sparklogfile: str,
        derbylogfile: str,
        metastore_db: str,
        catalog_name: str,
        storage: TableStorage,
        lake: LakeFormat,
        catalog: LakeCatalogs,
    ):
        selected_properties = {}
        # ============================================================
        # CORE CONFIGURATIONS FOR BOTH ICEBERG AND DELTA
        # ============================================================
        catalog_extension = ""
        catalog_format = ""
        all_jars = [
            "io.delta:delta-spark_4.0_2.13:4.4.1",
            "io.unitycatalog:unitycatalog-spark_2.13:0.4.1",
            "org.apache.iceberg:iceberg-aws-bundle:1.12.0",
            "org.apache.iceberg:iceberg-azure-bundle:1.12.0",
            "org.apache.iceberg:iceberg-spark-extensions-4.0_2.13:1.12.0",
            "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.12.0",
            "org.apache.spark:spark-avro_2.13:4.0.3",
            "org.apache.spark:spark-hadoop-cloud_2.13:4.0.3",
            "org.apache.paimon:paimon-spark-4.0_2.13:2.1.1",
            # Derby jars
            "org.apache.derby:derby:10.14.2.0",
            "org.apache.derby:derbytools:10.14.2.0",
            "org.datanucleus:datanucleus-core:4.1.17",
            "org.datanucleus:datanucleus-api-jdo:4.2.4",
            "org.datanucleus:datanucleus-rdbms:4.1.19",
        ]
        if lake == LakeFormat.Iceberg:
            catalog_extension = (
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
            )
            catalog_format = "org.apache.iceberg.spark.SparkCatalog"
        elif lake == LakeFormat.DeltaLake:
            catalog_extension = "io.delta.sql.DeltaSparkSessionExtension"
            catalog_format = (
                "io.unitycatalog.spark.UCSingleCatalog"
                if catalog == LakeCatalogs.Unity
                else "org.apache.spark.sql.delta.catalog.DeltaCatalog"
            )
        elif lake == LakeFormat.Paimon:
            catalog_extension = (
                "org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions"
            )
            catalog_format = "org.apache.paimon.spark.SparkCatalog"
        else:
            raise Exception("Unknown lake format")

        os.environ["PYSPARK_SUBMIT_ARGS"] = (
            f"--packages {','.join(all_jars)} pyspark-shell"
        )
        for k, val in env.items():
            os.environ[k] = val

        if random.randint(1, 100) <= 70:
            selected_properties = sample_from_dict(
                spark_properties, random.randint(0, len(spark_properties))
            )

        with self.spark_lock:
            from pyspark.sql import SparkSession

            self._cleanup_stale_spark_dirs()
            builder = SparkSession.builder
            builder.config("spark.sql.extensions", catalog_extension)
            builder.config(f"spark.sql.catalog.{catalog_name}", catalog_format)
            # Each SparkContext start copies the whole resolved `--packages` jar set
            # into a fresh `spark-<uuid>` scratch directory, removed only at JVM
            # shutdown. Keep those off the RAM-backed /tmp tmpfs, which a long run
            # fills up ("Disk quota exceeded" at context startup)
            builder.config("spark.local.dir", str(self.spark_local_dir))
            builder.config(
                "spark.driver.extraJavaOptions",
                f"-Dlog4j.configurationFile=file:{sparklogfile} -Dderby.stream.error.file={derbylogfile}",
            )
            builder.config(
                "spark.executor.extraJavaOptions",
                f"-Dlog4j.configurationFile=file:{sparklogfile} -Dderby.stream.error.file={derbylogfile}",
            )
            builder.config("spark.driver.memory", "16g")
            builder.config("spark.driver.memoryOverhead", "2g")

            # ============================================================
            # CATALOG CONFIGURATIONS
            # ============================================================
            if catalog == LakeCatalogs.Glue:
                # Mock AWS credentials
                builder.config("spark.driverEnv.AWS_ACCESS_KEY_ID", "testing")
                builder.config("spark.driverEnv.AWS_SECRET_ACCESS_KEY", "testing")
                builder.config("spark.driverEnv.AWS_SESSION_TOKEN", "testing")
                builder.config("spark.executorEnv.AWS_ACCESS_KEY_ID", "testing")
                builder.config("spark.executorEnv.AWS_SECRET_ACCESS_KEY", "testing")
                builder.config("spark.executorEnv.AWS_SESSION_TOKEN", "testing")

                if lake == LakeFormat.Iceberg:
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.catalog-impl",
                        "org.apache.iceberg.aws.glue.GlueCatalog",
                    )
                elif lake == LakeFormat.DeltaLake:
                    builder.config(
                        "spark.hadoop.hive.metastore.client.factory.class",
                        "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory",
                    )

                if storage == TableStorage.S3:
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.io-impl",
                        "org.apache.iceberg.aws.s3.S3FileIO",
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.s3.endpoint",
                        f"http://{cluster.minio_ip}:{cluster.minio_port}",
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.s3.access-key-id",
                        cluster.minio_access_key,
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.s3.secret-access-key",
                        cluster.minio_secret_key,
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.s3.signing-region",
                        "us-east-1",
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.s3.path-style-access", "true"
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.glue.endpoint",
                        f"http://localhost:{cluster.glue_catalog_port}",
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.glue.region", "us-east-1"
                    )

                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.warehouse",
                        "s3://warehouse-glue/data",
                    )
                elif storage == TableStorage.Azure:
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.io-impl",
                        "org.apache.iceberg.azure.AzureFileIO",
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.adls.account-name",
                        cluster.azurite_account,
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.adls.account-key",
                        cluster.azurite_key,
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.warehouse",
                        f"wasb://{cluster.azure_container_name}@{cluster.azurite_account}.blob.core.windows.net/warehouse-glue",
                    )
            elif catalog == LakeCatalogs.Hive:
                builder.config(
                    "spark.sql.catalog.hive.catalog-impl",
                    "org.apache.iceberg.hive.HiveCatalog",
                )

                builder.config(
                    f"spark.sql.catalog.{catalog_name}.uri",
                    f"thrift://{cluster.get_instance_ip('hive')}:{cluster.hms_catalog_port}",
                )
                if storage == TableStorage.S3:
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.io-impl",
                        "org.apache.iceberg.aws.s3.S3FileIO",
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.s3.endpoint",
                        f"http://{cluster.minio_ip}:{cluster.minio_port}",
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.s3.access-key-id",
                        cluster.minio_access_key,
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.s3.secret-access-key",
                        cluster.minio_secret_key,
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.s3.signing-region",
                        "us-east-1",
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.s3.path-style-access",
                        "true",
                    )

                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.warehouse",
                        "s3a://warehouse-hms/data",
                    )
                elif storage == TableStorage.Azure:
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.io-impl",
                        "org.apache.iceberg.azure.AzureFileIO",
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.adls.account-name",
                        cluster.azurite_account,
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.adls.account-key",
                        cluster.azurite_key,
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.warehouse",
                        f"wasb://{cluster.azure_container_name}@{cluster.azurite_account}.blob.core.windows.net/warehouse-hms",
                    )
            elif catalog == LakeCatalogs.REST or (
                catalog == LakeCatalogs.Unity and lake == LakeFormat.Iceberg
            ):
                builder.config(
                    f"spark.sql.catalog.{catalog_name}.catalog-impl",
                    "org.apache.iceberg.rest.RESTCatalog",
                )
                builder.config(
                    f"spark.sql.catalog.{catalog_name}.uri",
                    f"http://localhost:{'8085/api/2.1/unity-catalog/iceberg' if catalog == LakeCatalogs.Unity else cluster.iceberg_rest_catalog_port}",
                )
                if storage == TableStorage.S3:
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.io-impl",
                        "org.apache.iceberg.aws.s3.S3FileIO",
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.s3.endpoint",
                        f"http://{cluster.minio_ip}:{cluster.minio_port}",
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.s3.access-key-id",
                        cluster.minio_access_key,
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.s3.secret-access-key",
                        cluster.minio_secret_key,
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.s3.signing-region",
                        "us-east-1",
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.s3.path-style-access", "true"
                    )

                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.warehouse",
                        "s3://warehouse-rest/data",
                    )
                elif storage == TableStorage.Azure:
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.io-impl",
                        "org.apache.iceberg.azure.AzureFileIO",
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.adls.account-name",
                        cluster.azurite_account,
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.adls.account-key",
                        cluster.azurite_key,
                    )
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.warehouse",
                        f"wasb://{cluster.azure_container_name}@{cluster.azurite_account}.blob.core.windows.net/warehouse-rest",
                    )
            elif catalog == LakeCatalogs.Unity and lake == LakeFormat.DeltaLake:
                builder.config(
                    f"spark.sql.catalog.{catalog_name}.uri", "http://localhost:8085"
                )
                builder.config(f"spark.sql.catalog.{catalog_name}.token", "")
                builder.config("spark.sql.defaultCatalog", f"{catalog_name}")
            elif lake == LakeFormat.Iceberg:
                # Something as default for iceberg
                builder.config(f"spark.sql.catalog.{catalog_name}.type", "hadoop")
            elif lake == LakeFormat.DeltaLake:
                # Enable persistence
                builder.config(
                    "spark.hadoop.javax.jdo.option.ConnectionURL",
                    f"jdbc:derby:;databaseName={metastore_db};create=true",
                )
                builder.config(
                    "javax.jdo.option.ConnectionDriverName",
                    "org.apache.derby.jdbc.EmbeddedDriver",
                )
                builder.config("datanucleus.schema.autoCreateAll", "true")
                builder.config("datanucleus.fixedDatastore", "false")
                builder.config("spark.sql.catalogImplementation", "hive")
                builder.enableHiveSupport()
            elif lake == LakeFormat.Paimon:
                pass

            # ============================================================
            # STORAGE CONFIGURATIONS
            # ============================================================
            if storage == TableStorage.S3:
                # Driver environment
                builder.config(
                    "spark.driverEnv.MINIO_ACCESS_KEY", cluster.minio_access_key
                )
                builder.config(
                    "spark.driverEnv.MINIO_SECRET_KEY", cluster.minio_secret_key
                )
                # Executor environment
                builder.config(
                    "spark.executorEnv.MINIO_ACCESS_KEY", cluster.minio_access_key
                )
                builder.config(
                    "spark.executorEnv.MINIO_SECRET_KEY", cluster.minio_secret_key
                )

                if catalog not in (LakeCatalogs.Glue, LakeCatalogs.REST):
                    # S3A filesystem implementation
                    builder.config(
                        "spark.hadoop.fs.s3a.impl",
                        "org.apache.hadoop.fs.s3a.S3AFileSystem",
                    )
                    # MinIO endpoint and credentials
                    builder.config(
                        "spark.hadoop.fs.s3a.endpoint",
                        f"http://{cluster.minio_ip}:{cluster.minio_port}",
                    )
                    builder.config("spark.hadoop.fs.s3a.path.style.access", "true")
                    builder.config(
                        "spark.hadoop.fs.s3a.connection.ssl.enabled", "false"
                    )
                    builder.config(
                        "spark.hadoop.fs.s3a.access.key", cluster.minio_access_key
                    )
                    builder.config(
                        "spark.hadoop.fs.s3a.secret.key", cluster.minio_secret_key
                    )
                    builder.config(
                        "spark.hadoop.fs.s3a.aws.credentials.provider",
                        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
                    )
                    # iceberg-aws-bundle 1.10 ships an unrelocated AWS SDK >= 2.30 that
                    # shadows hadoop-aws' older bundle, so S3A's bulk DeleteObjects now
                    # sends CRC32 checksums instead of Content-MD5. The integration-test
                    # MinIO (RELEASE.2024-09-13) rejects that with "Missing required
                    # header ... Content-Md5" (e.g. the "Remove S3 Dir Markers" cleanup
                    # after df.write). Single-object deletes need no payload checksum,
                    # so fall back to them.
                    builder.config(
                        "spark.hadoop.fs.s3a.multiobjectdelete.enable", "false"
                    )

                if catalog == LakeCatalogs.NoCatalog:
                    warehouse = get_warehouse_uri(cluster, catalog_name, storage)
                    builder.config("spark.sql.warehouse.dir", warehouse)
                    builder.config(
                        f"spark.sql.catalog.{catalog_name}.warehouse", warehouse
                    )
            elif storage == TableStorage.Azure:
                # For Azurite local emulation
                builder.config(
                    "spark.hadoop.fs.azure.storage.emulator.account.name",
                    cluster.azurite_account,
                )
                builder.config(
                    f"spark.hadoop.fs.azure.account.key.{cluster.azurite_account}.blob.core.windows.net",
                    cluster.azurite_key,
                )
                # WASB implementation, ABFS is not compatible with Azurite?
                builder.config(
                    "spark.hadoop.fs.wasb.impl",
                    "org.apache.hadoop.fs.azure.NativeAzureFileSystem",
                )
                builder.config("spark.hadoop.fs.azure.always.use.https", "false")
                builder.config("spark.hadoop.fs.azure.ssl.enabled", "false")

                warehouse = get_warehouse_uri(cluster, catalog_name, storage)
                builder.config("spark.sql.warehouse.dir", warehouse)
                builder.config(
                    f"spark.sql.catalog.{catalog_name}.warehouse", warehouse
                )
            elif storage == TableStorage.Local:
                os.makedirs(get_local_base_path(catalog_name), exist_ok=True)

                builder.config(
                    "spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem"
                )
                warehouse = get_warehouse_uri(cluster, catalog_name, storage)
                builder.config("spark.sql.warehouse.dir", warehouse)
                builder.config(
                    f"spark.sql.catalog.{catalog_name}.warehouse", warehouse
                )
            else:
                raise Exception("Unknown storage")

            # ============================================================
            # FILE FORMAT CONFIGURATIONS
            # ============================================================
            # builder.config("spark.sql.sources.default", "parquet")
            # builder.config(f"spark.sql.catalog.{catalog_name}.write.format.default", "parquet")
            # builder.config(
            #    f"spark.sql.catalog.{catalog_name}.write.parquet.compression-codec", "snappy"
            # )
            # builder.config(
            #    f"spark.sql.catalog.{catalog_name}.compression.enabled",
            #    random.choice(["true", "false"]),
            # )
            # Support very old dates
            builder.config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
            builder.config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
            # Allow multiple sessions with different settings
            builder.config("spark.sql.adaptive.enabled", "true")
            # Allow to retain 0 hours on vacuum
            builder.config(
                "spark.databricks.delta.retentionDurationCheck.enabled", "false"
            )
            builder.config("spark.hadoop.zlib.compress.level", "DEFAULT_COMPRESSION")
            # Set timezone to match ClickHouse
            if "TZ" in env:
                builder.config("spark.sql.session.timeZone", env["TZ"])
            for k, val in env.items():
                builder.config(f"spark.executorEnv.{k}", val)

            # Random properties
            for key, val in selected_properties.items():
                builder.config(key, val())

            return builder.getOrCreate()
        return None

    def get_next_session(
        self,
        cluster,
        catalog_name: str,
        next_storage: TableStorage,
        next_lake: LakeFormat,
        next_catalog: LakeCatalogs,
    ):
        return self.get_spark(
            cluster,
            self.env,
            str(self.spark_log_config),
            str(self.derby_logger),
            str(self.metastore_db),
            catalog_name,
            next_storage,
            next_lake,
            next_catalog,
        )

    def run_query(self, session, query: str):
        self.logger.info(f"Running query: {query}")
        # Ignore spark_query_logger at the moment because this is multithreaded
        # with open(self.spark_query_logger, "a") as f:
        #    f.write(query + "\n")
        # session.sql takes a single statement; the Iceberg/Delta SQL-extension grammars are
        # stricter than Spark's base parser and reject a trailing ';' with "expecting <EOF>".
        session.sql(query.strip().rstrip(";"))

    def create_database(self, session, catalog_name: str):
        next_sql = f"CREATE DATABASE IF NOT EXISTS {catalog_name}.test;"
        self.run_query(session, next_sql)

    def create_lake_database(self, cluster, data) -> bool:
        saved_exception = None
        catalog = data["catalog"]
        catalog_name = data["database_name"]
        next_storage = TableStorage.storage_from_str(data["storage"])
        next_lake = LakeFormat.lakeformat_from_str(data["engine"])
        next_catalog = LakeCatalogs.catalog_from_str(catalog)
        next_catalog_impl = None

        # Load catalog if needed
        if next_lake == LakeFormat.Iceberg and next_storage == TableStorage.S3:
            params = {
                "s3.endpoint": f"http://{cluster.minio_ip}:{cluster.minio_port}",
                "s3.access-key-id": cluster.minio_access_key,
                "s3.secret-access-key": cluster.minio_secret_key,
                "s3.signing-region": "us-east-1",
                "s3.path-style-access": "true",
                "s3.connection-ssl.enabled": "false",
            }
            if next_catalog == LakeCatalogs.REST:
                params.update(
                    {
                        "type": "rest",
                        "uri": f"http://localhost:{cluster.iceberg_rest_catalog_port}",
                    }
                )
            elif next_catalog == LakeCatalogs.Glue:
                params.update(
                    {
                        "type": "glue",
                        "glue.endpoint": f"http://localhost:{cluster.glue_catalog_port}",
                        "glue.region": "us-east-1",
                        "glue.access-key-id": cluster.minio_access_key,
                        "glue.secret-access-key": cluster.minio_secret_key,
                    }
                )
            elif next_catalog == LakeCatalogs.Hive:
                params.update(
                    {
                        "type": "hive",
                        "uri": f"thrift://{cluster.get_instance_ip('hive')}:{cluster.hms_catalog_port}",
                        "client.region": "us-east-1",
                    }
                )
            else:
                raise Exception("I have not implemented this case yet")
            next_catalog_impl = load_catalog(catalog_name, **params)
        elif next_lake == LakeFormat.Iceberg and next_storage == TableStorage.Azure:
            params = {
                "adls.account-name": cluster.azurite_account,
                "adls.account-key": cluster.azurite_key,
            }
            if next_catalog == LakeCatalogs.REST:
                params.update(
                    {
                        "type": "rest",
                        "uri": f"http://localhost:{cluster.iceberg_rest_catalog_port}",
                    }
                )
            elif next_catalog == LakeCatalogs.Glue:
                params.update(
                    {
                        "type": "glue",
                        "glue.endpoint": f"http://localhost:{cluster.glue_catalog_port}",
                        "glue.region": "us-east-1",
                    }
                )
            elif next_catalog == LakeCatalogs.Hive:
                params.update(
                    {
                        "type": "hive",
                        "uri": f"thrift://{cluster.get_instance_ip('hive')}:{cluster.hms_catalog_port}",
                    }
                )
            else:
                raise Exception("I have not implemented this case yet")
            next_catalog_impl = load_catalog(catalog_name, **params)
        elif next_catalog == LakeCatalogs.Unity:
            self.start_uc_server()
            self.logger.info(f"Creating unity catalog {catalog_name}")
            self.run_unity_cmd(["catalog", "create", "--name", catalog_name])
        elif next_lake == LakeFormat.Paimon:
            pass
        else:
            raise Exception("I have not implemented this case yet")

        with self.catalogs_lock:
            self.catalogs[catalog_name] = DolorCatalog(
                catalog_name,
                next_catalog,
                next_catalog_impl,
            )
        if next_lake == LakeFormat.Iceberg and next_storage in (
            TableStorage.S3,
            TableStorage.Azure,
        ):
            try:
                self.logger.info(f"Creating Iceberg catalog {catalog_name}")
                next_catalog_impl.create_namespace("test")
            except Exception:
                pass  # already exists
        elif next_lake == LakeFormat.DeltaLake and next_storage == TableStorage.S3:
            try:
                self.logger.info(f"Creating Delta Lake catalog {catalog_name}")
                self.run_unity_cmd(
                    ["schema", "create", "--catalog", catalog_name, "--name", "test"]
                )
            except Exception:
                pass  # already exists
        else:
            with self.spark_lock:
                next_session = None
                try:
                    next_session = self.get_next_session(
                        cluster, catalog_name, next_storage, next_lake, next_catalog
                    )
                    self.create_database(next_session, catalog_name)
                except Exception as e:
                    saved_exception = e
                finally:
                    if next_session is not None:
                        next_session.stop()
            if saved_exception is not None:
                with self.catalogs_lock:
                    self.catalogs.pop(catalog_name, None)
                raise saved_exception
        return True

    def create_lake_table(self, cluster, data) -> bool:
        saved_exception = None
        if data["engine"] == "file":
            return self.file_handler.create_table(cluster, data)
        if data["engine"] in self.STREAMING_ENGINES:
            return self.streaming_handlers[data["engine"]].create_table(
                data["database_name"],
                data["table_name"],
                data["topic"],
                data["group"],
                data["format"],
                data["columns"],
            )
        catalog_name = data["catalog_name"]
        next_storage = TableStorage.storage_from_str(data["storage"])
        next_lake = LakeFormat.lakeformat_from_str(data["engine"])
        next_table_generator = LakeTableGenerator.get_next_generator(next_lake)
        catalog_type = LakeCatalogs.NoCatalog
        catalog_impl = None

        self.catalogs_lock.acquire()
        if catalog_name not in self.catalogs:
            self.catalogs[catalog_name] = DolorCatalog(
                catalog_name,
                LakeCatalogs.NoCatalog,
                None,
            )
            self.catalogs_lock.release()
            saved_exception = None
            with self.spark_lock:
                next_session = None
                try:
                    next_session = self.get_next_session(
                        cluster,
                        catalog_name,
                        next_storage,
                        next_lake,
                        LakeCatalogs.NoCatalog,
                    )
                    self.create_database(next_session, catalog_name)
                except Exception as e:
                    saved_exception = e
                finally:
                    if next_session is not None:
                        next_session.stop()
            if saved_exception is not None:
                with self.catalogs_lock:
                    self.catalogs.pop(catalog_name, None)
                raise saved_exception
        else:
            catalog_type = self.catalogs[catalog_name].catalog_type
            catalog_impl = self.catalogs[catalog_name].catalog_impl
            self.catalogs_lock.release()

        # No-catalog DeltaLake tables all share `spark_catalog`, whose `test` database is
        # created once and whose Hive LOCATION then pins the first table's storage. Name the
        # location explicitly so Spark writes where the ClickHouse engine points.
        next_location = None
        if catalog_type == LakeCatalogs.NoCatalog and next_lake == LakeFormat.DeltaLake:
            next_location = (
                f"{get_warehouse_uri(cluster, catalog_name, next_storage)}"
                f"/test.db/{data['table_name']}"
            )

        next_sql, next_table = next_table_generator.generate_create_table_ddl(
            catalog_name,
            data["database_name"],
            data["table_name"],
            data["columns"],
            data["format"],
            data["deterministic"] > 0,
            next_storage,
            catalog_type,
            next_location,
        )
        with self.spark_lock:
            next_session = self.get_next_session(
                cluster,
                catalog_name,
                next_storage,
                next_lake,
                catalog_type,
            )
            try:
                if (
                    next_lake == LakeFormat.Iceberg
                    and next_storage == TableStorage.S3
                    and catalog_type
                    in (LakeCatalogs.Hive, LakeCatalogs.REST, LakeCatalogs.Glue)
                ):
                    next_info = next_table_generator.create_catalog_table(
                        catalog_impl, data["columns"], next_table
                    )
                    self.logger.info(f"Created catalog table: {next_info}")
                elif catalog_type == LakeCatalogs.NoCatalog:
                    self.run_query(next_session, next_sql)
                else:
                    raise Exception("I have not implemented this case yet")

                # Register only after the table actually exists: a failed CREATE must
                # not leave a phantom entry that every later operation trips over
                with self.catalogs_lock:
                    self.catalogs[catalog_name].spark_tables[
                        data["table_name"]
                    ] = next_table

                if random.randint(1, 5) != 5:
                    self.data_generator.insert_random_data(next_session, next_table)
            except Exception as e:
                saved_exception = e
            next_session.stop()
        if saved_exception is not None:
            raise saved_exception
        return True

    def update_or_check_table(self, cluster, data) -> bool:
        res = False
        next_table = None
        next_session = None
        saved_exception = None
        catalog_name = data["catalog_name"]
        catalog_type = LakeCatalogs.NoCatalog
        run_background_worker = data["async"] == 0 and random.randint(1, 2) == 1

        if data["engine"] not in self.STREAMING_ENGINES + ("file",):
            with self.catalogs_lock:
                next_table = self.catalogs[catalog_name].spark_tables[
                    data["table_name"]
                ]
                catalog_type = self.catalogs[catalog_name].catalog_type

        if run_background_worker:

            def my_new_task():
                client = Client(
                    host=(
                        cluster.instances["node0"].ip_address
                        if hasattr(cluster, "instances")
                        else "localhost"
                    ),
                    port=9000,
                    command=cluster.client_bin_path,
                )
                nloops = random.randint(1, 50)
                is_file = data["engine"] == "file"
                tbl = (
                    quote_ch_table_path(data["catalog_name"], data["table_name"])
                    if data["engine"] in self.STREAMING_ENGINES + ("file",)
                    else next_table.get_clickhouse_path()
                )
                # For File tables, reuse the reader's decode settings so these concurrent
                # probes tolerate the same truncated/empty files and deliberately-skipped
                # columns the checker does (engine_file_skip_empty_files + the per-format
                # allow-missing-columns flags), exercising real reads instead of noise the
                # BackgroundWorker would just log and swallow.
                file_table = None
                if is_file:
                    with self.file_handler.file_lock:
                        file_table = self.file_handler.file_tables.get(
                            (data["catalog_name"], data["table_name"])
                        )
                for _ in range(nloops):
                    if self.worker.is_paused():
                        # The update is over, and BuzzHouse may drop the table from now on
                        break
                    if file_table is not None:
                        # Recompute per probe to rotate the reader/decoder choices
                        settings = f" SETTINGS {self.file_handler._full_decode_settings(file_table)}"
                    elif is_file:
                        settings = " SETTINGS engine_file_skip_empty_files = 1"
                    elif data["engine"] in self.STREAMING_ENGINES:
                        # Consumes the messages, racing with the views that read the table
                        settings = " SETTINGS stream_like_engine_allow_direct_select = 1"
                    else:
                        settings = ""
                    query = f"SELECT * FROM {tbl} LIMIT 100{settings};"
                    try:
                        client.query(query, timeout=60)
                    except QueryRuntimeException as e:
                        # Broken messages and data files fail some reads on purpose, the next ones still run
                        lines = str(e).splitlines()
                        error = next((line for line in lines if line.startswith("Code:")), lines[0])
                        self.logger.info(f"Background read failed: {query} {error}")
                    time.sleep(1)

            self.worker.set_task_function(my_new_task)
            self.worker.resume()

        try:
            if data["engine"] in self.STREAMING_ENGINES:
                res = self.streaming_handlers[data["engine"]].update_table(
                    data["catalog_name"], data["table_name"]
                )
            elif data["engine"] in ("file", "iceberg", "deltalake", "paimon"):
                is_file = data["engine"] == "file"
                with self.spark_lock:
                    # File tables have no Spark catalog behind them, so any local session works;
                    # catalog_type already defaults to NoCatalog for them
                    next_session = self.get_next_session(
                        cluster,
                        "file_tables" if is_file else catalog_name,
                        (
                            TableStorage.storage_from_str("local")
                            if is_file
                            else next_table.storage
                        ),
                        (
                            LakeFormat.lakeformat_from_str("iceberg")
                            if is_file
                            else next_table.lake_format
                        ),
                        catalog_type,
                    )
                    try:
                        if is_file:
                            res = self.file_handler.update_or_check_table(
                                cluster, next_session, data
                            )
                        elif random.randint(1, 10) < 8:
                            res = self.data_generator.update_table(
                                next_session, next_table
                            )
                        else:
                            res = self.table_check.check_table(
                                cluster, next_session, next_table
                            )
                    finally:
                        next_session.stop()
        except Exception as e:
            saved_exception = e
        if run_background_worker:
            self.worker.pause()
        if saved_exception is not None:
            raise saved_exception
        return res

    def close_sessions(self):
        # Stop Unity catalog server
        with self.catalogs_lock:
            if self.uc_server is not None and self.uc_server.poll() is None:
                self.uc_server.kill()
                self.uc_server.wait()
        # Stop Spark session
        with self.spark_lock:
            from pyspark.sql import SparkSession

            spark = SparkSession.getActiveSession()
            if spark:
                spark.stop()
