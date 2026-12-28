#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: `DataLakeCatalog` requires Avro and Parquet.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Record the actual REST create request. A failed query alone does not tell us whether the table was created.
python3 - "$CLICKHOUSE_CLIENT" "$CLICKHOUSE_DATABASE" <<'PY'
import json
import shlex
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

created = []
drops = []
overrides = {}


class Catalog(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, body, status=200):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def table(self, name):
        # Only the existing table has an endpoint, returned when delegation is requested.
        config = {}
        if name == "existing" and self.headers.get("X-Iceberg-Access-Delegation") == "vended-credentials":
            config = {"s3.endpoint": url, "s3.access-key-id": "key", "s3.secret-access-key": "secret"}
        self.reply({
            "metadata": {
                "format-version": 2, "location": f"s3://bucket/ns/{name}", "current-schema-id": 0,
                "schemas": [{"type": "struct", "schema-id": 0, "identifier-field-ids": [],
                             "fields": [{"id": 1, "name": "id", "required": True, "type": "long"}]}],
            },
            "config": config,
        })

    def do_GET(self):
        path = self.path.partition("?")[0]
        if path == "/v1/config":
            self.reply({"defaults": {"default-base-location": "abfss://wh@lake.dfs.core.windows.net/"}, "overrides": overrides})
        elif path == "/v1/namespaces/ns":
            self.reply({"namespace": ["ns"], "properties": {"location": "s3://bucket/ns"}})
        elif path == "/v1/namespaces/ns/tables/existing":
            self.table("existing")
        elif path == "/v1/namespaces/ns/tables/new" and "new" in created:
            self.table("new")
        else:
            if path == "/v1/namespaces/ns/tables/held":
                # `EXISTS` keeps a reference to the database until this request returns.
                drops.append(run(f"DROP DATABASE {db}; DROP NAMED COLLECTION {nc}"))
            self.reply({"error": {"code": 404, "type": "NoSuchTableException", "message": "Not found"}}, 404)

    do_HEAD = do_GET

    def do_POST(self):
        if self.path != "/v1/namespaces/ns/tables":
            return self.reply({}, 404)
        name = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["name"]
        created.append(name)
        self.table(name)


client = shlex.split(sys.argv[1]) + [
    "--ast_fuzzer_runs=0", "--allow_database_iceberg=1",
    "--parallel_replicas_for_cluster_engines=0", "--check_named_collection_dependencies=1",
]
db = sys.argv[2] + "_datalake_destination"
nc = db + "_keys"


def run(sql):
    return subprocess.run(client + ["-q", sql], capture_output=True, text=True, timeout=60)


def query(sql, reject=False):
    result = run(sql)
    if reject:
        assert result.returncode and "BAD_ARGUMENTS" in result.stderr, result.stderr
        assert "Override not allowed for 'url'" in result.stderr, result.stderr
    else:
        assert result.returncode == 0, result.stderr
        return result.stdout


def check_definition(name, endpoint):
    definition = query(f"SHOW CREATE TABLE {db}.`ns.{name}` FORMAT TSVRaw")
    # The only engine argument is the resolved table URL, without the collection or credentials.
    assert f"('{endpoint}/bucket/ns/{name}/')" in definition, definition
    assert nc not in definition, definition


with ThreadingHTTPServer(("127.0.0.1", 0), Catalog) as server:
    url = f"http://127.0.0.1:{server.server_port}"
    threading.Thread(target=server.serve_forever, daemon=True).start()
    cleanup = f"DROP DATABASE IF EXISTS {db} SYNC; DROP NAMED COLLECTION IF EXISTS {nc}"
    try:
        query(cleanup)
        query(f"CREATE NAMED COLLECTION {nc} AS url='s3://bucket/ns/existing' NOT OVERRIDABLE, "
              "access_key_id='key', secret_access_key='secret'")
        create_database = f"CREATE DATABASE {db} ENGINE = DataLakeCatalog('{url}', {nc}) SETTINGS catalog_type='rest', warehouse='demo'"
        query(create_database)
        # The table is on S3 despite the Azure default. Its endpoint takes precedence over its matching location.
        query(f"DESCRIBE TABLE {db}.`ns.existing`", reject=True)
        # Without an explicit endpoint the new table's location comes from the namespace.
        create = f"CREATE TABLE {db}.`ns.new` (id Int64) ENGINE = IcebergS3"
        query(create, reject=True)
        assert not created, created
        print("Rejected before creation")
        query(f"ALTER NAMED COLLECTION {nc} SET url='s3://bucket/ns/new/' NOT OVERRIDABLE")
        query(create)
        assert created == ["new"], created
        print("Created at the allowed location")
        # Reload the catalog with a default endpoint. A matching S3 location no longer suffices.
        query(f"DROP DATABASE {db} SYNC")
        overrides["s3.endpoint"] = f"{url}/storage"
        query(create_database)
        query(f"DESCRIBE TABLE {db}.`ns.new`", reject=True)
        query(f"ALTER NAMED COLLECTION {nc} SET url='s3://bucket/ns/another' NOT OVERRIDABLE")
        query(f"CREATE TABLE {db}.`ns.another` (id Int64) ENGINE = IcebergS3", reject=True)
        assert created == ["new"], created
        # The table-specific endpoint still takes precedence over the catalog default.
        query(f"ALTER NAMED COLLECTION {nc} SET url='{url}/storage' NOT OVERRIDABLE")
        query(f"DESCRIBE TABLE {db}.`ns.existing`", reject=True)
        check_definition("new", f"{url}/storage")
        query(f"ALTER NAMED COLLECTION {nc} SET url='{url}' NOT OVERRIDABLE")
        check_definition("existing", url)
        query(f"EXISTS TABLE {db}.`ns.held`")
        assert len(drops) == 1 and drops[0].returncode == 0, drops
        print("Released collection while a reader holds the database")
    finally:
        query(cleanup)
        server.shutdown()
PY
