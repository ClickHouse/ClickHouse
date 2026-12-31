#!/usr/bin/env python3

import base64
import gzip
import http.client
import io
import json
import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from urllib.parse import quote

import boto3
import pyarrow as pa
import pytest
import requests
import urllib3
from minio import Minio
from minio.error import S3Error
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import ListType, LongType, NestedField, StringType

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import minio_access_key, minio_secret_key
from helpers.mock_servers import start_mock_servers
from helpers.s3_tools import minio_user
from test_storage_s3.test_sts import run_s3_mocks

cluster = ClickHouseCluster(__file__)

# Ambient credentials of the server. Only the STS call is signed with them.
AWS_ENV = {"AWS_ACCESS_KEY_ID": "aws", "AWS_SECRET_ACCESS_KEY": "aws123"}

# Web identity of the server. A warehouse with the credential type `server` uses it.
WEB_IDENTITY_TOKEN_FILE = "/etc/clickhouse-server/config.d/web_identity_token"
# Same as the content of `configs/web_identity_token`.
WEB_IDENTITY_TOKEN = "web-identity-token-of-the-server"
WEB_IDENTITY_STS_PORT = "8080"
SERVER_ROLE_ARN = "arn:aws:iam::123456789012:role/server"
WEB_IDENTITY_ENV = {
    "AWS_ROLE_ARN": SERVER_ROLE_ARN,
    "AWS_WEB_IDENTITY_TOKEN_FILE": WEB_IDENTITY_TOKEN_FILE,
    "AWS_ROLE_SESSION_NAME": "miniorole",
    "AWS_ENDPOINT_URL_STS": f"http://sts.amazonaws.com:{WEB_IDENTITY_STS_PORT}",
}
# MinIO has no roles, so this MinIO user plays `SERVER_ROLE_ARN`. Its policy is `configs/server_role_policy.json`.
# The mock STS gives temporary credentials of this user to the server.
MINIO_USER = "minio_user"
MINIO_USER_SECRET = "minio_user_secret"

node = cluster.add_instance(
    "node",
    main_configs=[
        "configs/iceberg_rest_catalog.xml",
        "configs/s3.xml",
        "configs/ssl_conf.xml",
        "configs/server.crt",
        "configs/server.key",
        "configs/dhparam.pem",
        "configs/startup_scripts.xml",
        "configs/web_identity_token",
    ],
    user_configs=["configs/users.xml"],
    env_variables={**AWS_ENV, **WEB_IDENTITY_ENV},
    with_minio=True,
    with_zookeeper=True,
    stay_alive=True,
)

node_aux = cluster.add_instance(
    "node_aux",
    main_configs=[
        "configs/iceberg_rest_catalog_aux.xml",
        "configs/auxiliary_zookeeper.xml",
        "configs/s3.xml",
    ],
    env_variables=AWS_ENV,
    with_minio=True,
    with_zookeeper=True,
)

# Mock STS. It hands out the keys of `minio_user` when the session name and external id match.
sts = cluster.add_instance(
    name="sts.amazonaws.com",
    hostname="sts.amazonaws.com",
    image="clickhouse/python-bottle",
    tag="latest",
    stay_alive=True,
)
sts.stop_clickhouse(kill=True)

DEFAULT_AUTH = ("default", "")

CATALOG_PORT = 8182
CATALOG_SECURE_PORT = 8183
KEEPER_PARENT = "/clickhouse/iceberg_rest_catalog"
KEEPER_ROOT = f"{KEEPER_PARENT}/my_warehouse"
FORMAT_VERSION = 5
BUCKET = "warehouse"
BASE_LOCATION = f"s3://{BUCKET}/my_warehouse"
# The catalog puts each table at `<namespace location or base location>/<TABLES_DIRECTORY>/<table uuid>`.
TABLES_DIRECTORY = "__clickhouse_tables"
ROLE_SESSION_NAME = "miniorole"
EXTERNAL_ID = "miniexternalid"
CREDENTIAL = {
    "type": "aws_role",
    "role_arn": "arn:aws:iam::123456789012:role/warehouse",
    "external_id": EXTERNAL_ID,
    "role_session_name": ROLE_SESSION_NAME,
}

# Iceberg JSON schema as a client sends it in CreateTableRequest.
DEFAULT_SCHEMA = {
    "type": "struct",
    "schema-id": 0,
    "identifier-field-ids": [],
    "fields": [
        {"id": 1, "name": "id", "required": True, "type": "long"},
        {"id": 2, "name": "name", "required": False, "type": "string"},
    ],
}


keeper = None
# Keys that the mock STS hands out. The fixture sets them.
sts_access_key = None
sts_secret_key = None


def wait_catalog_ready(timeout=60, instance=None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            requests.get(catalog_url("/v1/config", instance), timeout=1)
            return
        except requests.exceptions.ConnectionError:
            time.sleep(0.1)
    raise AssertionError("Catalog port did not start accepting connections")


def warehouse_definition(base_location, warehouse_uuid, credential=CREDENTIAL):
    return {"format_version": FORMAT_VERSION, "uuid": warehouse_uuid, "base_location": base_location, "credential": credential}


WAREHOUSES_URL = "/management/v1/warehouses"


def create_warehouse(name, base_location, expected_code=200, auth=None, instance=None):
    body = {"name": name, "base_location": base_location, "credential": CREDENTIAL}
    return catalog_request("POST", WAREHOUSES_URL, json=body, expected_code=expected_code, auth=auth, instance=instance)


def delete_warehouse(name, expected_code=204, auth=None):
    return catalog_request("DELETE", f"{WAREHOUSES_URL}/{name}", expected_code=expected_code, auth=auth)


HIDDEN_CREDENTIAL = {**CREDENTIAL, "external_id": "[HIDDEN]", "role_session_name": "[HIDDEN]"}


def stored_warehouse_definition(name, keeper_parent=KEEPER_PARENT):
    return json.loads(get_keeper().get(f"{keeper_parent}/{name}")[0])


# The uuid subtree of `my_warehouse`. The server generates the uuid, so it is read from the definition.
def keeper_store_root(keeper_parent=KEEPER_PARENT):
    warehouse_uuid = stored_warehouse_definition("my_warehouse", keeper_parent)["uuid"]
    return f"{keeper_parent}/my_warehouse/{warehouse_uuid}"


# Starts the mock STS for the web identity.
# The mock gets its credentials from MinIO, so it needs `MINIO_USER`.
def run_web_identity_sts():
    test_dir = os.path.dirname(__file__)
    minio = cluster.minio_docker_id
    minio_address = f"{cluster.minio_host}:{cluster.minio_port}"

    def mc(*args):
        cluster.exec_in_container(minio, ["mc", *args])

    policy_file = "/tmp/server_role_policy.json"
    cluster.copy_file_to_container(minio, os.path.join(test_dir, "configs/server_role_policy.json"), policy_file)
    mc("alias", "set", "root", f"http://{minio_address}", minio_access_key, minio_secret_key)
    mc("admin", "user", "add", "root", MINIO_USER, MINIO_USER_SECRET)
    mc("admin", "policy", "create", "root", "server_role_policy", policy_file)
    mc("admin", "policy", "attach", "root", "server_role_policy", "--user", MINIO_USER)

    args = [SERVER_ROLE_ARN, WEB_IDENTITY_TOKEN, minio_address, MINIO_USER, MINIO_USER_SECRET, sts_access_key]
    start_mock_servers(
        cluster,
        os.path.join(test_dir, "s3_mocks"),
        [("web_identity_sts.py", "sts.amazonaws.com", WEB_IDENTITY_STS_PORT, args)],
    )


@pytest.fixture(scope="module")
def started_cluster():
    global keeper, sts_access_key, sts_secret_key
    try:
        cluster.start()
        # The server logs vended keys on debug builds, and the MinIO root password must not reach the logs.
        # So the mock STS hands out the keys of a separate MinIO user.
        with minio_user(cluster, ["s3:*"]) as (sts_access_key, sts_secret_key):
            run_s3_mocks(cluster, [ROLE_SESSION_NAME, EXTERNAL_ID, sts_access_key, sts_secret_key])
            run_web_identity_sts()
            # One Keeper session for the whole module. It reconnects on its own if Keeper restarts.
            keeper = cluster.get_kazoo_client("zoo1")
            keeper.ensure_path("/aux_root")
            if not cluster.minio_client.bucket_exists(BUCKET):
                cluster.minio_client.make_bucket(BUCKET)
            wait_catalog_ready()
            wait_catalog_ready(instance=node_aux)
            # The first warehouse of each node. The catalog parent node does not exist in Keeper yet.
            create_warehouse("my_warehouse", BASE_LOCATION)
            # A bucket root with a trailing slash as the base location.
            create_warehouse("my_warehouse", f"s3://{BUCKET}/", instance=node_aux)
            yield cluster
    finally:
        if keeper is not None:
            keeper.stop()
            keeper.close()
            keeper = None
        cluster.shutdown()


def catalog_url(path, instance=None):
    instance = instance or node
    return f"http://{instance.ip_address}:{CATALOG_PORT}{path}"


def get_keeper():
    # The server may write through another Keeper replica, and a replica answers reads from its own state.
    # `sync` makes this client's replica apply every acknowledged write, so the reads after the call see them.
    keeper.sync("/")
    return keeper


def restart_node():
    node.restart_clickhouse()
    wait_catalog_ready()


def catalog_request(
    method, path, json=None, params=None, expected_code=200, auth=None, headers=None, instance=None
):
    response = requests.request(
        method, catalog_url(path, instance), json=json, params=params, auth=auth, headers=headers
    )
    assert response.status_code == expected_code, (
        f"Expected {expected_code}, got {response.status_code}. "
        f"Response: {response.text}"
    )
    return response


def assert_error_shape(response, expected_type):
    error = response.json()["error"]
    assert error["type"] == expected_type
    assert error["code"] == response.status_code
    assert error["message"]


def create_namespace(name_levels, properties=None, expected_code=200):
    body = {"namespace": name_levels}
    if properties is not None:
        body["properties"] = properties
    return catalog_request(
        "POST", "/v1/my_warehouse/namespaces", json=body, expected_code=expected_code
    )


def update_namespace_properties(
    name_levels, updates=None, removals=None, expected_code=200, auth=None
):
    body = {}
    if updates is not None:
        body["updates"] = updates
    if removals is not None:
        body["removals"] = removals
    namespace = "\x1f".join(name_levels)
    return catalog_request(
        "POST",
        f"/v1/my_warehouse/namespaces/{namespace}/properties",
        json=body,
        expected_code=expected_code,
        auth=auth,
    )


def drop_namespace(name_levels, expected_code=204, auth=None):
    namespace = "\x1f".join(name_levels)
    return catalog_request(
        "DELETE",
        f"/v1/my_warehouse/namespaces/{namespace}",
        expected_code=expected_code,
        auth=auth,
    )


def load_namespace_properties(name_levels):
    namespace = "\x1f".join(name_levels)
    response = catalog_request("GET", f"/v1/my_warehouse/namespaces/{namespace}")
    return response.json()["properties"]


def list_namespaces(parent=None):
    params = {"parent": parent} if parent is not None else None
    response = catalog_request("GET", "/v1/my_warehouse/namespaces", params=params)
    return response.json()["namespaces"]


def tables_url(ns, table=None):
    url = f"/v1/my_warehouse/namespaces/{ns}/tables"
    if table is not None:
        url += f"/{table}"
    return url


def create_table(ns, name, schema=DEFAULT_SCHEMA, expected_code=200, auth=None, headers=None, **extra):
    body = {"name": name, "schema": schema, **extra}
    return catalog_request(
        "POST", tables_url(ns), json=body, expected_code=expected_code, auth=auth, headers=headers
    )


def list_tables(ns):
    response = catalog_request("GET", tables_url(ns))
    return [identifier["name"] for identifier in response.json()["identifiers"]]


def table_exists(ns, table):
    response = requests.head(catalog_url(tables_url(ns, table)))
    assert response.status_code in (204, 404), response.text
    assert response.text == ""
    return response.status_code == 204


def drop_table(ns, table, expected_code=204, auth=None):
    return catalog_request(
        "DELETE", tables_url(ns, table), expected_code=expected_code, auth=auth
    )


def location_node(location):
    # Every table location has one node under `locations`. Create adds it, drop removes it.
    # A Keeper node name cannot contain `/`, so the server encodes the location first.
    # Same rule as `escapeForFileName`: ASCII letters, digits and `_` stay, every other byte becomes `%XX`.
    escaped_location = "".join(
        chr(b) if (b < 128 and chr(b).isalnum()) or b == ord("_") else f"%{b:02X}"
        for b in location.encode()
    )
    return f"{keeper_store_root()}/locations/{escaped_location}"


def rename_table(source_ns, source, dest_ns, dest, expected_code=204, auth=None):
    body = {
        "source": {"namespace": source_ns, "name": source},
        "destination": {"namespace": dest_ns, "name": dest},
    }
    return catalog_request(
        "POST", "/v1/my_warehouse/tables/rename", json=body, expected_code=expected_code, auth=auth
    )


def register_table(ns, name, metadata_location, expected_code=200, auth=None, headers=None, **extra):
    body = {"name": name, "metadata-location": metadata_location, **extra}
    return catalog_request(
        "POST",
        f"/v1/my_warehouse/namespaces/{ns}/register",
        json=body,
        expected_code=expected_code,
        auth=auth,
        headers=headers,
    )


def unregister_table(ns, table, expected_code=200, auth=None):
    return catalog_request(
        "POST", tables_url(ns, table) + "/unregister", expected_code=expected_code, auth=auth
    )


def metadata_key(metadata_location):
    prefix = f"s3://{BUCKET}/"
    assert metadata_location.startswith(prefix), metadata_location
    return metadata_location[len(prefix) :]


def list_metadata_files(location):
    prefix = metadata_key(location) + "/metadata/"
    return [
        obj.object_name
        for obj in cluster.minio_client.list_objects(BUCKET, prefix, recursive=True)
    ]


def commit_table(ns, table, requirements, updates, expected_code=200, auth=None, headers=None):
    return catalog_request(
        "POST",
        tables_url(ns, table),
        json={"requirements": requirements, "updates": updates},
        expected_code=expected_code,
        auth=auth,
        headers=headers,
    )


# The server does not open the manifest list, so a fake path is enough for HTTP-level tests.
def fake_snapshot(snapshot_id, sequence_number):
    return {
        "snapshot-id": snapshot_id,
        "sequence-number": sequence_number,
        "timestamp-ms": int(time.time() * 1000),
        "manifest-list": f"{BASE_LOCATION}/fake/snap-{snapshot_id}.avro",
        "summary": {"operation": "append"},
        "schema-id": 0,
    }


# Format version 3 snapshot also carries its row id range.
def fake_v3_snapshot(snapshot_id, sequence_number, first_row_id, added_rows):
    return {**fake_snapshot(snapshot_id, sequence_number), "first-row-id": first_row_id, "added-rows": added_rows}


def append_updates(snapshot):
    return [
        {"action": "add-snapshot", "snapshot": snapshot},
        {
            "action": "set-snapshot-ref",
            "ref-name": "main",
            "type": "branch",
            "snapshot-id": snapshot["snapshot-id"],
        },
    ]


# `None` means "main must not exist yet", as pyiceberg sends it.
def assert_main_at(snapshot_id):
    return [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": snapshot_id}]


def table_change(ns, table, requirements, updates):
    return {
        "identifier": {"namespace": [ns], "name": table},
        "requirements": requirements,
        "updates": updates,
    }


def commit_transaction(changes, expected_code=204, auth=None):
    return catalog_request(
        "POST",
        "/v1/my_warehouse/transactions/commit",
        json={"table-changes": changes},
        expected_code=expected_code,
        auth=auth,
    )


def load_table(ns, table, auth=None, headers=None):
    return catalog_request("GET", tables_url(ns, table), auth=auth, headers=headers).json()


def stage_create_table(ns, name, schema=DEFAULT_SCHEMA, expected_code=200, headers=None, **extra):
    return create_table(
        ns, name, schema=schema, expected_code=expected_code, headers=headers, **{"stage-create": True, **extra}
    )


# The updates a client sends to finish a staged create.
def create_updates_from_metadata(metadata):
    return [
        {"action": "assign-uuid", "uuid": metadata["table-uuid"]},
        {"action": "upgrade-format-version", "format-version": metadata["format-version"]},
        {"action": "add-schema", "schema": metadata["schemas"][0]},
        {"action": "set-current-schema", "schema-id": -1},
        {"action": "add-spec", "spec": metadata["partition-specs"][0]},
        {"action": "set-default-spec", "spec-id": -1},
        {"action": "add-sort-order", "sort-order": metadata["sort-orders"][0]},
        {"action": "set-default-sort-order", "sort-order-id": -1},
        {"action": "set-location", "location": metadata["location"]},
        {"action": "set-properties", "updates": metadata["properties"]},
    ]


ASSERT_CREATE = [{"type": "assert-create"}]


def load_pyiceberg_catalog():
    return load_catalog(
        "ch",
        **{
            "uri": catalog_url(""),
            "type": "rest",
            "warehouse": "my_warehouse",
            "auth": {"type": "basic", "basic": {"username": "default", "password": ""}},
            "s3.endpoint": f"http://{cluster.minio_ip}:{cluster.minio_port}",
            "s3.access-key-id": minio_access_key,
            "s3.secret-access-key": minio_secret_key,
        },
    )


def create_database_query():
    token = base64.b64encode(":".join(DEFAULT_AUTH).encode()).decode()
    return f"""
        DROP DATABASE IF EXISTS rest_tables_db;
        SET allow_experimental_database_iceberg = 1;
        CREATE DATABASE rest_tables_db
        ENGINE = DataLakeCatalog('http://localhost:{CATALOG_PORT}/v1', '{minio_access_key}', '{minio_secret_key}')
        SETTINGS catalog_type = 'rest', warehouse = 'my_warehouse',
            storage_endpoint = 'http://minio1:9001/{BUCKET}', vended_credentials = 0,
            auth_header = 'Authorization: Basic {token}'
        """


def test_config(started_cluster):
    response = catalog_request(
        "GET", "/v1/config", params={"warehouse": "my_warehouse"}
    )
    result = response.json()
    assert result["overrides"]["prefix"] == "my_warehouse"
    assert result["defaults"] == {}
    assert result["endpoints"] == [
        "GET /v1/config",
        "POST /v1/{prefix}/tables/rename",
        "POST /v1/{prefix}/transactions/commit",
        "GET /v1/{prefix}/namespaces",
        "POST /v1/{prefix}/namespaces",
        "GET /v1/{prefix}/namespaces/{namespace}",
        "HEAD /v1/{prefix}/namespaces/{namespace}",
        "DELETE /v1/{prefix}/namespaces/{namespace}",
        "POST /v1/{prefix}/namespaces/{namespace}/properties",
        "GET /v1/{prefix}/namespaces/{namespace}/tables",
        "POST /v1/{prefix}/namespaces/{namespace}/tables",
        "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "POST /v1/{prefix}/namespaces/{namespace}/register",
        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/unregister",
        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics",
        "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials",
    ]

    response = catalog_request("GET", "/v1/config", expected_code=400)
    assert_error_shape(response, "BadRequestException")

    response = catalog_request(
        "GET", "/v1/config", params={"warehouse": "unknown"}, expected_code=404
    )
    assert_error_shape(response, "NoSuchWarehouseException")

    response = catalog_request(
        "GET", "/v1/config", params={"warehouse": ""}, expected_code=404
    )
    assert_error_shape(response, "NoSuchWarehouseException")


def test_namespaces(started_cluster):
    ns = f"sales_{uuid.uuid4().hex[:8]}"

    # The location must be inside the warehouse bucket.
    location = f"{BASE_LOCATION}/sales/"
    response = create_namespace([ns], properties={"location": location})
    result = response.json()
    assert result["namespace"] == [ns]
    assert result["properties"] == {"location": location}

    response = create_namespace([ns], expected_code=409)
    assert_error_shape(response, "AlreadyExistsException")

    create_namespace([ns, "eu"])

    top_level = list_namespaces()
    assert [ns] in top_level
    assert [ns, "eu"] not in top_level

    assert list_namespaces(parent=ns) == [[ns, "eu"]]

    # Multi-part namespaces are joined with the unit separator 0x1F (url encoded `%1F`),
    # which is the spec default when /config does not override `namespace-separator`.
    create_namespace([ns, "eu", "west"])
    assert list_namespaces(parent=ns) == [[ns, "eu"]]
    assert list_namespaces(parent=f"{ns}\x1feu") == [[ns, "eu", "west"]]
    assert list_namespaces(parent=f"{ns}\x1feu\x1fwest") == []

    response = requests.head(
        catalog_url(f"/v1/my_warehouse/namespaces/{ns}%1Feu%1Fwest")
    )
    assert response.status_code == 204, response.text

    response = catalog_request(
        "GET",
        "/v1/my_warehouse/namespaces",
        params={"parent": f"{ns}\x1fmissing"},
        expected_code=404,
    )
    assert_error_shape(response, "NoSuchNamespaceException")

    response = catalog_request(
        "GET",
        "/v1/my_warehouse/namespaces",
        params={"parent": "missing"},
        expected_code=404,
    )
    assert_error_shape(response, "NoSuchNamespaceException")


def test_namespace_location_with_embedded_bucket(started_cluster):
    # `s3://warehouse/s3://other/x` names bucket `warehouse` on the surface, but the S3 layer
    # re-parses the key and would write to `other`. Refuse it like a plain other-bucket location.
    ns = f"esc_{uuid.uuid4().hex[:8]}"
    for location in (
        f"s3://other/{ns}",
        f"s3://{BUCKET}/s3://other/{ns}",
        f"s3://{BUCKET}/{ns}/s3://other/x",
    ):
        create_namespace([ns], properties={"location": location}, expected_code=400)


def test_namespace_location_with_reserved_component(started_cluster):
    # Tables of the namespace would land inside the directories that the catalog assigns.
    ns = f"reserved_{uuid.uuid4().hex[:8]}"
    for location in (
        f"{BASE_LOCATION}/{TABLES_DIRECTORY}",
        f"{BASE_LOCATION}/{TABLES_DIRECTORY}/{uuid.uuid4()}",
        f"{BASE_LOCATION}/{ns}/{TABLES_DIRECTORY}/x/y",
    ):
        response = create_namespace([ns], properties={"location": location}, expected_code=400)
        assert "reserved path component" in response.json()["error"]["message"]

    # The compare is exact.
    create_namespace([ns], properties={"location": f"{BASE_LOCATION}/{ns}/{TABLES_DIRECTORY}_x"})


def test_create_namespace_creates_parents(started_cluster):
    ns = f"parents_{uuid.uuid4().hex[:8]}"

    create_namespace([ns, "eu", "west"])

    assert [ns] in list_namespaces()
    assert list_namespaces(parent=ns) == [[ns, "eu"]]
    assert list_namespaces(parent=f"{ns}\x1feu") == [[ns, "eu", "west"]]

    # The parents are created with empty properties, and creating them again conflicts.
    response = create_namespace([ns, "eu"], expected_code=409)
    assert_error_shape(response, "AlreadyExistsException")


def test_namespace_exists(started_cluster):
    ns = f"exists_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])

    response = requests.head(catalog_url(f"/v1/my_warehouse/namespaces/{ns}"))
    assert response.status_code == 204, response.text
    assert response.text == ""

    response = requests.head(catalog_url("/v1/my_warehouse/namespaces/missing"))
    assert response.status_code == 404, response.text
    assert response.text == ""


def test_load_namespace(started_cluster):
    ns = f"load_{uuid.uuid4().hex[:8]}"
    create_namespace([ns], properties={"owner": "asya"})

    response = catalog_request("GET", f"/v1/my_warehouse/namespaces/{ns}")
    assert response.json() == {"namespace": [ns], "properties": {"owner": "asya"}}

    catalog_request("GET", "/v1/my_warehouse/namespaces/missing", expected_code=404)


def test_update_namespace_properties(started_cluster):
    ns = f"props_{uuid.uuid4().hex[:8]}"
    create_namespace([ns], properties={"owner": "asya", "a": "1"})

    response = update_namespace_properties(
        [ns], updates={"owner": "bob", "b": "2"}, removals=["a", "zzz"]
    )
    assert response.json() == {
        "updated": ["b", "owner"],
        "removed": ["a"],
        "missing": ["zzz"],
    }
    assert load_namespace_properties([ns]) == {"b": "2", "owner": "bob"}

    response = update_namespace_properties(
        [ns], updates={"owner": "x"}, removals=["owner"], expected_code=422
    )
    assert_error_shape(response, "UnprocessableEntityException")

    response = update_namespace_properties(
        ["missing"], updates={"owner": "x"}, expected_code=404
    )
    assert_error_shape(response, "NoSuchNamespaceException")

    # The location must be inside the warehouse bucket and outside the catalog directories, same as on create.
    for location in ["http://x", "s3://other-bucket/x", f"{BASE_LOCATION}/{TABLES_DIRECTORY}/x"]:
        response = update_namespace_properties(
            [ns], updates={"location": location}, expected_code=400
        )
        assert_error_shape(response, "BadRequestException")
    assert load_namespace_properties([ns]) == {"b": "2", "owner": "bob"}

    location = f"{BASE_LOCATION}/props/"
    update_namespace_properties([ns], updates={"location": location})
    assert load_namespace_properties([ns])["location"] == location

    for body in [{"updates": "x"}, {"removals": "x"}, []]:
        response = requests.post(
            catalog_url(f"/v1/my_warehouse/namespaces/{ns}/properties"), json=body
        )
        assert response.status_code == 400, response.text
        assert_error_shape(response, "BadRequestException")


def test_drop_namespace(started_cluster):
    ns = f"drop_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_namespace([ns, "child"])
    create_table(f"{ns}\x1fchild", "t")

    response = drop_namespace([ns, "child"], expected_code=409)
    assert_error_shape(response, "NamespaceNotEmptyException")
    response = drop_namespace([ns], expected_code=409)
    assert_error_shape(response, "NamespaceNotEmptyException")

    drop_table(f"{ns}\x1fchild", "t")
    drop_namespace([ns, "child"])
    response = requests.head(catalog_url(f"/v1/my_warehouse/namespaces/{ns}\x1fchild"))
    assert response.status_code == 404
    assert list_namespaces(parent=ns) == []

    ns_path = f"{keeper_store_root()}/namespaces/{ns}"
    ns_uuid = get_keeper().get(ns_path)[0].decode()
    drop_namespace([ns])
    response = drop_namespace([ns], expected_code=404)
    assert_error_shape(response, "NoSuchNamespaceException")
    assert [ns] not in list_namespaces()
    assert not get_keeper().exists(ns_path)

    # Parents created implicitly stay until they are dropped explicitly.
    create_namespace([ns, "a", "b"])
    # A re-created name gets a new uuid, so a stale property update cannot reach it.
    assert get_keeper().get(ns_path)[0].decode() != ns_uuid
    drop_namespace([ns, "a", "b"])
    response = requests.head(catalog_url(f"/v1/my_warehouse/namespaces/{ns}\x1fa"))
    assert response.status_code == 204
    drop_namespace([ns, "a"])
    drop_namespace([ns])


def test_malformed_create_namespace(started_cluster):
    for body in [
        None,
        {},
        {"namespace": []},
        {"namespace": [""]},
        {"namespace": ["a\x1fb"]},
        {"namespace": ["ok", "a\x1fb"]},
    ]:
        response = requests.post(catalog_url("/v1/my_warehouse/namespaces"), json=body)
        assert response.status_code == 400, response.text
        assert_error_shape(response, "BadRequestException")


def test_not_implemented(started_cluster):
    response = catalog_request(
        "POST", "/v1/my_warehouse/namespaces/sales/tables/t/plan", expected_code=406
    )
    assert_error_shape(response, "UnsupportedOperationException")

    response = requests.head(catalog_url("/v1/my_warehouse/namespaces/sales/views/v"))
    assert response.status_code == 406

    # Views and functions are part of the spec, but there are no plans for this server to support them.
    response = catalog_request(
        "GET", "/v1/my_warehouse/namespaces/sales/functions", expected_code=406
    )
    assert_error_shape(response, "UnsupportedOperationException")

    response = catalog_request(
        "GET", "/v1/my_warehouse/namespaces/sales/views", expected_code=406
    )
    assert_error_shape(response, "UnsupportedOperationException")


def test_not_found_shape(started_cluster):
    response = catalog_request("GET", "/v1/nonsense", expected_code=404)
    assert_error_shape(response, "NotFoundException")

    response = catalog_request(
        "GET", "/v1/other_warehouse/namespaces", expected_code=404
    )
    assert_error_shape(response, "NotFoundException")


def test_error_response_keeps_connection_usable(started_cluster):
    # Routing rejects each POST. Its body must not leak into the next request on the same connection.
    # http.client never reconnects on its own, so a closed socket fails the follow-up GET.
    body = json.dumps({"name": "t"})
    connection = http.client.HTTPConnection(node.ip_address, CATALOG_PORT)
    try:
        for path, expected_code in [
            ("/v1/other_warehouse/namespaces/ns/tables", 404),
            ("/v1/my_warehouse/namespaces/ns/tables/t/plan", 406),
        ]:
            connection.request(
                "POST", path, body=body, headers={"Content-Type": "application/json"}
            )
            response = connection.getresponse()
            text = response.read().decode()
            assert response.status == expected_code, text
            assert response.getheader("Connection", "").lower() != "close", text
            connection.request("GET", "/v1/config?warehouse=my_warehouse")
            response = connection.getresponse()
            text = response.read().decode()
            assert response.status == 200, text
            assert json.loads(text)["overrides"]["prefix"] == "my_warehouse"
    finally:
        connection.close()


def wait_listening(url, expected):
    for _ in range(100):
        try:
            requests.get(url, timeout=1, verify=False)
            listening = True
        except requests.exceptions.ConnectionError:
            listening = False
        if listening == expected:
            return
        time.sleep(0.1)
    raise AssertionError(f"{url} listening={listening}, expected {expected}")


def test_stop_start_listen(started_cluster):
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    ns = f"persistent_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])

    plain_url = catalog_url("/v1/config")
    secure_url = f"https://{node.ip_address}:{CATALOG_SECURE_PORT}/v1/config"

    # Both listeners share one server type, so one command stops both.
    node.query("SYSTEM STOP LISTEN ICEBERG REST CATALOG")
    wait_listening(plain_url, False)
    wait_listening(secure_url, False)

    node.query("SYSTEM START LISTEN ICEBERG REST CATALOG")
    wait_listening(plain_url, True)
    wait_listening(secure_url, True)

    assert [ns] in list_namespaces()


def test_survives_server_restart(started_cluster):
    ns = f"restart_{uuid.uuid4().hex[:8]}"
    create_namespace([ns], properties={"owner": "asya"})
    create_namespace([ns, "eu"])
    create_table(ns, "events")
    node.query(clickhouse_catalog_database_query("ch_restart_db"))
    server_warehouse_name = f"server_{uuid.uuid4().hex[:8]}"
    create_server_warehouse(server_warehouse_name)

    try:
        # A full restart drops all server state, so the namespaces must come back from Keeper.
        restart_node()

        # A `server` warehouse loads as the first S3 operation after the restart.
        assert catalog_request("GET", f"/v1/{server_warehouse_name}/namespaces").json()["namespaces"] == []
        delete_warehouse(server_warehouse_name)

        assert [ns] in list_namespaces()
        assert list_namespaces(parent=ns) == [[ns, "eu"]]

        response = requests.head(catalog_url(f"/v1/my_warehouse/namespaces/{ns}%1Feu"))
        assert response.status_code == 204, response.text

        # The database loads from its stored definition and reaches the catalog again.
        assert node.query(f"SELECT count() FROM ch_restart_db.`{ns}.events`") == "0\n"
    finally:
        node.query("DROP DATABASE IF EXISTS ch_restart_db")

    zk = get_keeper()
    ns_path = f"{keeper_store_root()}/namespaces/{ns}"
    ns_uuid = zk.get(ns_path)[0].decode()
    assert zk.get(f"{ns_path}/{ns_uuid}")[0] == b'{"owner":"asya"}'


def test_startup_query_to_own_catalog(started_cluster):
    # A startup script, like a refreshable view, can query a `DataLakeCatalog` database that points to the catalog
    # of this server, before the server is ready. The catalog must answer by then, otherwise the startup waits
    # for the timeouts of the catalog client.
    ns = f"startup_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "events")
    table = f"rest_tables_db.`{ns}.events`"

    node.query(create_database_query())
    try:
        node.query(f"INSERT INTO {table} SETTINGS allow_insert_into_iceberg = 1 VALUES (1, 'a'), (2, 'b')")
        # The script from `configs/startup_scripts.xml` runs while these tables exist.
        node.query("CREATE TABLE own_catalog_startup_rows (rows UInt64) ENGINE = MergeTree ORDER BY ()")
        node.query(f"CREATE VIEW own_catalog_events AS SELECT * FROM {table}")

        restart_node()

        assert node.query("SELECT rows FROM own_catalog_startup_rows") == "2\n"
    finally:
        node.query("DROP VIEW IF EXISTS own_catalog_events SYNC")
        node.query("DROP TABLE IF EXISTS own_catalog_startup_rows SYNC")
        node.query("DROP DATABASE IF EXISTS rest_tables_db")


def test_authentication(started_cluster):
    # (basic auth, headers, is_ok)
    cases = [
        (DEFAULT_AUTH, None, True),
        (("default", "wrong"), None, False),
        (("no_such_user", ""), None, False),
        (None, {"X-ClickHouse-User": "default", "X-ClickHouse-Key": ""}, True),
        (None, {"X-ClickHouse-User": "default", "X-ClickHouse-Key": "wrong"}, False),
    ]
    for auth, headers, is_ok in cases:
        response = catalog_request(
            "GET",
            "/v1/my_warehouse/namespaces",
            expected_code=200 if is_ok else 401,
            auth=auth,
            headers=headers,
        )
        if not is_ok:
            assert_error_shape(response, "NotAuthorizedException")


def test_create_namespace_rejects_readonly(started_cluster):
    ns = f"forbidden_{uuid.uuid4().hex[:8]}"
    body = {"namespace": [ns]}

    # `allow_ddl = 0` permits writes but not structural changes, and a namespace is structure.
    for user, word in [("readonly_user", "readonly"), ("no_ddl_user", "DDL")]:
        # Reading is allowed for everyone who can log in.
        catalog_request("GET", "/v1/my_warehouse/namespaces", auth=(user, ""))

        response = catalog_request(
            "POST",
            "/v1/my_warehouse/namespaces",
            json=body,
            auth=(user, ""),
            expected_code=403,
        )
        assert_error_shape(response, "ForbiddenException")
        assert word in response.json()["error"]["message"]
        assert [ns] not in list_namespaces()

    create_namespace([ns])
    assert [ns] in list_namespaces()

    for user in ["readonly_user", "no_ddl_user"]:
        response = update_namespace_properties(
            [ns], updates={"owner": "bob"}, auth=(user, ""), expected_code=403
        )
        assert_error_shape(response, "ForbiddenException")
        response = drop_namespace([ns], auth=(user, ""), expected_code=403)
        assert_error_shape(response, "ForbiddenException")
    assert load_namespace_properties([ns]) == {}


def test_table_ddl_rejects_readonly(started_cluster):
    ns = f"forbidden_tables_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "existing")

    # `allow_ddl = 0` permits writes but not structural changes, and a table is structure.
    for user in ["readonly_user", "no_ddl_user"]:
        auth = (user, "")
        # Reads are allowed.
        catalog_request("GET", tables_url(ns, "existing"), auth=auth)

        response = create_table(ns, "forbidden", auth=auth, expected_code=403)
        assert_error_shape(response, "ForbiddenException")
        response = drop_table(ns, "existing", auth=auth, expected_code=403)
        assert_error_shape(response, "ForbiddenException")
        response = rename_table([ns], "existing", [ns], "renamed", auth=auth, expected_code=403)
        assert_error_shape(response, "ForbiddenException")
        response = register_table(
            ns, "forbidden", f"{BASE_LOCATION}/x/metadata/v1.metadata.json", auth=auth, expected_code=403
        )
        assert_error_shape(response, "ForbiddenException")
        response = unregister_table(ns, "existing", auth=auth, expected_code=403)
        assert_error_shape(response, "ForbiddenException")

    response = commit_table(ns, "existing", [], [], auth=("readonly_user", ""), expected_code=403)
    assert_error_shape(response, "ForbiddenException")
    # A commit without schema updates is a data change, so `allow_ddl = 0` does not block it.
    commit_table(ns, "existing", [], [], auth=("no_ddl_user", ""))

    change = [table_change(ns, "existing", [], [])]
    response = commit_transaction(change, auth=("readonly_user", ""), expected_code=403)
    assert_error_shape(response, "ForbiddenException")
    commit_transaction(change, auth=("no_ddl_user", ""))

    # A schema update changes the columns, so `allow_ddl = 0` blocks it.
    schema_update = [{"action": "set-current-schema", "schema-id": 0}]
    commit_table(ns, "existing", [], schema_update, auth=("no_ddl_user", ""), expected_code=403)
    # Format version upgrade needs DDL access too.
    upgrade = [{"action": "upgrade-format-version", "format-version": 3}]
    commit_table(ns, "existing", [], upgrade, auth=("no_ddl_user", ""), expected_code=403)
    change = [table_change(ns, "existing", [], schema_update)]
    commit_transaction(change, auth=("no_ddl_user", ""), expected_code=403)

    assert list_tables(ns) == ["existing"]


def test_auth_failure_does_not_poison_connection(started_cluster):
    session = requests.Session()
    response = session.get(
        catalog_url("/v1/my_warehouse/namespaces"), auth=("default", "wrong")
    )
    assert response.status_code == 401
    response = session.get(
        catalog_url("/v1/my_warehouse/namespaces"), auth=DEFAULT_AUTH
    )
    assert response.status_code == 200


def test_client_auth_header(started_cluster):
    # (credentials, is_ok)
    cases = [
        (b"default:", True),
        (b"default:wrong", False),
    ]
    for credentials, is_ok in cases:
        token = base64.b64encode(credentials).decode()
        # The client fetches /v1/config on CREATE DATABASE, so wrong credentials fail there with the server's 401.
        query = f"""
            DROP DATABASE IF EXISTS rest_client_auth_db;
            SET allow_experimental_database_iceberg = 1;
            CREATE DATABASE rest_client_auth_db
            ENGINE = DataLakeCatalog('http://localhost:{CATALOG_PORT}/v1')
            SETTINGS catalog_type = 'rest', warehouse = 'my_warehouse',
                auth_header = 'Authorization: Basic {token}'
            """
        if is_ok:
            node.query(query)
            node.query("DROP DATABASE IF EXISTS rest_client_auth_db")
        else:
            error = node.query_and_get_error(query)
            assert "401" in error, error


def test_clickhouse_rest_catalog_client(started_cluster):
    ns = f"client_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "events")
    level = "a b?#%41+/é&:;=@"
    create_namespace([ns, level], properties={"location": f"{BASE_LOCATION}/{ns}_special"})
    create_table(f"{ns}%1F{quote(level, safe='')}", "events")
    create_table(ns, "t?#x")

    node.query(f"""
        DROP DATABASE IF EXISTS rest_client_db;
        SET allow_experimental_database_iceberg = 1;
        CREATE DATABASE rest_client_db
        ENGINE = DataLakeCatalog('http://localhost:{CATALOG_PORT}/v1', '{minio_access_key}', '{minio_secret_key}')
        SETTINGS catalog_type = 'rest', warehouse = 'my_warehouse',
            storage_endpoint = 'http://minio1:9001/{BUCKET}', vended_credentials = 0
        """)
    try:
        tables = node.query("SHOW TABLES FROM rest_client_db").splitlines()
        assert f"{ns}.events" in tables
        assert node.query(f"SELECT count() FROM rest_client_db.`{ns}.events`") == "0\n"
        assert node.query(
            f"DESCRIBE rest_client_db.`{ns}.events` FORMAT TSVRaw SETTINGS describe_compact_output = 1"
        ) == "id\tInt64\nname\tNullable(String)\n"
        assert f"{ns}.{level}.events" in tables
        assert node.contains_in_log(f"Requesting: .*/namespaces/{ns}%1F{quote(level, safe='')}/tables")
        assert f"{ns}.t%3F%23x" in tables
        assert node.query(f"SELECT count() FROM rest_client_db.`{ns}.{level}.events`") == "0\n"
        assert node.query(f"EXISTS TABLE rest_client_db.`{ns}.t%3F%23x`") == "1\n"
    finally:
        node.query("DROP DATABASE IF EXISTS rest_client_db")


def test_clickhouse_rest_catalog_client_location_not_a_uri(started_cluster):
    # A location is an object key, so it may hold characters that a URI cannot.
    suffix = uuid.uuid4().hex[:8]
    directories = {
        f"client_location_{suffix}": "a b \u00e9#50%",
        # Readable before with `%41` read literally, so it must stay that way.
        f"client_location_q_{suffix}": "q?x%41y",
    }
    for ns, directory in directories.items():
        create_namespace([ns], properties={"location": f"{BASE_LOCATION}/custom/{ns}/{directory}"})
        create_table(ns, "events")
    encoded_ns = f"client_location_e_{suffix}"
    create_namespace([encoded_ns], properties={"location": f"{BASE_LOCATION}/custom/{encoded_ns}/a%20b"})
    create_table(encoded_ns, "events")

    node.query(f"""
        DROP DATABASE IF EXISTS rest_client_location_db;
        SET allow_experimental_database_iceberg = 1;
        CREATE DATABASE rest_client_location_db
        ENGINE = DataLakeCatalog('http://localhost:{CATALOG_PORT}/v1', '{minio_access_key}', '{minio_secret_key}')
        SETTINGS catalog_type = 'rest', warehouse = 'my_warehouse',
            storage_endpoint = 'http://minio1:9001/{BUCKET}', vended_credentials = 0
        """)
    try:
        for ns in directories:
            assert node.query(f"SELECT count() FROM rest_client_location_db.`{ns}.events`") == "0\n"
        # A location the catalog returns already encoded keeps its escape.
        assert f"/custom/{encoded_ns}/a%20b/{TABLES_DIRECTORY}/" in node.query(
            f"SHOW CREATE TABLE rest_client_location_db.`{encoded_ns}.events`"
        )
    finally:
        node.query("DROP DATABASE IF EXISTS rest_client_location_db")


# The database takes storage keys from the catalog, because `vended_credentials` is on by default.
def clickhouse_catalog_database_query(name, extra_settings="", warehouse="my_warehouse"):
    return f"""
        DROP DATABASE IF EXISTS {name};
        SET allow_experimental_database_iceberg = 1;
        CREATE DATABASE {name}
        ENGINE = DataLakeCatalog
        SETTINGS catalog_type = 'clickhouse', warehouse = '{warehouse}',
            storage_endpoint = 'http://minio1:9001/{BUCKET}'{extra_settings}
        """


def test_clickhouse_catalog_type(started_cluster):
    """A database with `catalog_type = 'clickhouse'` calls the catalog of this server without HTTP."""
    ns = f"chclient_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "events")
    db = "ch_catalog_db"
    table = f"{db}.`{ns}.events`"

    node.query(clickhouse_catalog_database_query(db))
    try:
        # Requests without a body.
        assert f"{ns}.events" in node.query(f"SHOW TABLES FROM {db}").splitlines()
        assert node.query(f"SELECT count() FROM {table}") == "0\n"

        # Requests with a body: a commit, a create and a drop.
        node.query(f"INSERT INTO {table} SETTINGS allow_insert_into_iceberg = 1 VALUES (1, 'a'), (2, 'b')")
        assert node.query(f"SELECT count() FROM {table}") == "2\n"

        node.query(
            f"CREATE TABLE {db}.`{ns}.created` (id Int64, name String) ENGINE = IcebergS3",
            settings={"allow_experimental_database_iceberg": 1},
        )
        # An external client sees the same catalog state.
        assert table_exists(ns, "created")

        node.query(f"DROP TABLE {db}.`{ns}.created`")
        assert not table_exists(ns, "created")
    finally:
        node.query(f"DROP DATABASE IF EXISTS {db}")


def test_clickhouse_catalog_type_static_credentials(started_cluster):
    """With `vended_credentials = 0`, a database with `catalog_type = 'clickhouse'` uses storage keys from its settings."""
    ns = f"chstatic_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "events")
    db = "ch_catalog_static_db"
    table = f"{db}.`{ns}.events`"

    static_credentials = f"""
        , vended_credentials = 0,
        aws_access_key_id = '{minio_access_key}',
        aws_secret_access_key = '{minio_secret_key}'
    """
    node.query(clickhouse_catalog_database_query(db, static_credentials))
    try:
        assert node.query(f"SELECT count() FROM {table}") == "0\n"
        node.query(f"INSERT INTO {table} SETTINGS allow_insert_into_iceberg = 1 VALUES (1, 'a'), (2, 'b')")
        assert node.query(f"SELECT id, name FROM {table} ORDER BY id") == "1\ta\n2\tb\n"
    finally:
        node.query(f"DROP DATABASE IF EXISTS {db}")


def test_clickhouse_catalog_type_uses_database_grants(started_cluster):
    """The catalog checks no user for a request from a database, so the grants on the database decide."""
    ns = f"chgrants_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "events")

    node.query(clickhouse_catalog_database_query("ch_grants_db"))
    node.query("DROP USER IF EXISTS catalog_reader")
    node.query("CREATE USER catalog_reader IDENTIFIED WITH no_password")
    try:
        select = f"SELECT count() FROM ch_grants_db.`{ns}.events`"
        error = node.query_and_get_error(select, user="catalog_reader")
        assert "ACCESS_DENIED" in error, error

        node.query("GRANT SELECT ON ch_grants_db.* TO catalog_reader")
        assert node.query(select, user="catalog_reader") == "0\n"
    finally:
        node.query("DROP DATABASE IF EXISTS ch_grants_db")
        node.query("DROP USER IF EXISTS catalog_reader")


def test_clickhouse_client_creates_table(started_cluster):
    """A pathless CREATE TABLE lets the embedded catalog choose the location and write the first metadata file."""
    ns = f"client_create_{uuid.uuid4().hex[:8]}"
    db = "rest_client_create_db"
    node.query(f"""
        DROP DATABASE IF EXISTS {db};
        SET allow_experimental_database_iceberg = 1;
        CREATE DATABASE {db}
        ENGINE = DataLakeCatalog('http://localhost:{CATALOG_PORT}/v1', '{minio_access_key}', '{minio_secret_key}')
        SETTINGS catalog_type = 'rest', warehouse = 'my_warehouse',
            storage_endpoint = 'http://minio1:9001/{BUCKET}', vended_credentials = 0
        """)

    def create_query(table, if_not_exists=False):
        clause = "IF NOT EXISTS " if if_not_exists else ""
        return f"CREATE TABLE {clause}{db}.`{ns}.{table}` (id Int64, name String) ENGINE = IcebergS3"

    create_settings = {"allow_experimental_database_iceberg": 1}

    try:
        # The client creates the namespace on the way.
        node.query(create_query("events"), settings=create_settings)
        assert [ns] in list_namespaces()

        result = catalog_request("GET", tables_url(ns, "events")).json()
        location = result["metadata"]["location"]
        table_uuid = result["metadata"]["table-uuid"]
        assert location == f"{BASE_LOCATION}/{TABLES_DIRECTORY}/{table_uuid}"
        assert result["metadata-location"] == f"{location}/metadata/v1-{table_uuid}.metadata.json"

        node.query(create_query("events", if_not_exists=True), settings=create_settings)
        error = node.query_and_get_error(create_query("events"), settings=create_settings)
        assert "already exists" in error, error

        # The catalog schema has no column kinds, so a special column cannot be sent.
        error = node.query_and_get_error(
            f"CREATE TABLE {db}.`{ns}.special` (id Int64, doubled Int64 MATERIALIZED id * 2) ENGINE = IcebergS3",
            settings=create_settings,
        )
        assert "Special columns" in error, error

        # The server does not implement UpdateTable yet, so the table stays empty.
        assert node.query(f"SELECT count() FROM {db}.`{ns}.events`") == "0\n"

        # The codec setting reaches the catalog as a table property, so the catalog writes a gzip file.
        node.query(create_query("zipped"), settings={**create_settings, "iceberg_metadata_compression_method": "gzip"})
        result = catalog_request("GET", tables_url(ns, "zipped")).json()
        assert result["metadata"]["properties"] == {"write.metadata.compression-codec": "gzip"}
        assert result["metadata-location"].endswith(".gz.metadata.json")
        assert node.query(f"SELECT count() FROM {db}.`{ns}.zipped`") == "0\n"

        # PARTITION BY becomes the partition spec and ORDER BY becomes the sort order of the create request.
        node.query(
            f"CREATE TABLE {db}.`{ns}.sorted` (id Int64, name String) ENGINE = IcebergS3 PARTITION BY name ORDER BY id",
            settings=create_settings,
        )
        metadata = catalog_request("GET", tables_url(ns, "sorted")).json()["metadata"]
        spec_fields = metadata["partition-specs"][0]["fields"]
        assert [(f["source-id"], f["field-id"], f["transform"]) for f in spec_fields] == [(2, 1000, "identity")]
        assert metadata["default-spec-id"] == 0
        order_fields = metadata["sort-orders"][0]["fields"]
        assert [(f["source-id"], f["transform"], f["direction"]) for f in order_fields] == [(1, "identity", "asc")]
        assert metadata["default-sort-order-id"] == 1

        # Iceberg has no equivalent of PRIMARY KEY or SAMPLE BY.
        for clause in ("PRIMARY KEY id", "SAMPLE BY id"):
            error = node.query_and_get_error(
                f"CREATE TABLE {db}.`{ns}.unsupported` (id Int64, name String) ENGINE = IcebergS3 ORDER BY id {clause}",
                settings=create_settings,
            )
            assert "PRIMARY KEY and SAMPLE BY clauses are not supported" in error, error
    finally:
        node.query(f"DROP DATABASE IF EXISTS {db}")


def test_keeper_layout(started_cluster):
    ns = f"layout-{uuid.uuid4().hex[:8]}"
    create_namespace([ns, "eu-west"], properties={"owner": "asya"})
    result = create_table(f"{ns}\x1feu-west", "my.table").json()

    zk = get_keeper()
    stored = stored_warehouse_definition("my_warehouse")
    assert stored == warehouse_definition(BASE_LOCATION, stored["uuid"])
    store_root = keeper_store_root()
    assert sorted(zk.get_children(store_root)) == ["locations", "namespaces", "tables_by_uuid"]

    # Levels are escaped like file names, so the tree stays walkable with a Keeper client.
    escaped = ns.replace("-", "%2D")
    parent_path = f"{store_root}/namespaces/{escaped}"
    child_path = f"{parent_path}/namespaces/eu%2Dwest"
    # The uuid is in the path, so a property update cannot target a namespace re-created under the same name.
    parent_uuid = zk.get(parent_path)[0].decode()
    child_uuid = zk.get(child_path)[0].decode()
    assert sorted(zk.get_children(parent_path)) == sorted(
        ["namespaces", "tables", parent_uuid]
    )
    assert sorted(zk.get_children(child_path)) == sorted(
        ["namespaces", "tables", child_uuid]
    )
    assert zk.get(f"{parent_path}/{parent_uuid}")[0] == b"{}"
    assert zk.get(f"{child_path}/{child_uuid}")[0] == b'{"owner":"asya"}'

    # The guard child binds the name to the uuid, so a drop or rename cannot act on a table re-created under the same name.
    table_path = f"{child_path}/tables/my%2Etable"
    table_uuid = result["metadata"]["table-uuid"]
    location = result["metadata"]["location"]
    assert zk.get_children(f"{child_path}/tables") == ["my%2Etable"]
    assert json.loads(zk.get(table_path)[0]) == {"uuid": table_uuid, "location": location}
    assert zk.get_children(table_path) == [table_uuid]
    assert zk.get(f"{store_root}/tables_by_uuid/{table_uuid}")[0] == result["metadata-location"].encode()

    assert zk.exists(location_node(location))

    assert list_namespaces(parent=ns) == [[ns, "eu-west"]]
    assert list_tables(f"{ns}\x1feu-west") == ["my.table"]


def test_create_and_load_table(started_cluster):
    ns = f"tables_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])

    result = create_table(ns, "events").json()
    metadata = result["metadata"]
    table_uuid = metadata["table-uuid"]
    assert metadata["format-version"] == 2
    # The directory name is the table uuid. Namespace and table names are not in the path.
    assert metadata["location"] == f"{BASE_LOCATION}/{TABLES_DIRECTORY}/{table_uuid}"
    assert metadata["schemas"][0]["fields"] == DEFAULT_SCHEMA["fields"]
    assert metadata["last-column-id"] == 2
    assert metadata["partition-specs"] == [{"spec-id": 0, "fields": []}]
    assert metadata["snapshots"] == []
    assert result["metadata-location"] == (
        f"{metadata['location']}/metadata/v1-{table_uuid}.metadata.json"
    )

    loaded = catalog_request("GET", tables_url(ns, "events")).json()
    assert loaded == result

    # Creating it again leaks no second metadata file next to the first one.
    response = create_table(ns, "events", expected_code=409)
    assert_error_shape(response, "TableAlreadyExistsException")
    assert list_metadata_files(metadata["location"]) == [
        metadata_key(result["metadata-location"])
    ]

    # Nested ids count, partition fields reference the schema, and `format-version` is not a property.
    schema_nested = {
        "type": "struct",
        "fields": [
            {"id": 1, "name": "a", "required": False, "type": "int"},
            {
                "id": 2,
                "name": "m",
                "required": False,
                "type": {"type": "map", "key-id": 3, "key": "string", "value-id": 4, "value": "int", "value-required": False},
            },
        ],
    }
    spec = {"spec-id": 5, "fields": [{"source-id": 1, "field-id": 1001, "name": "a_p", "transform": "identity"}]}
    order = {"order-id": 7, "fields": [{"source-id": 1, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}]}
    result = create_table(
        ns,
        "nested",
        schema=schema_nested,
        **{"partition-spec": spec, "write-order": order, "properties": {"format-version": "2", "owner": "asya"}},
    ).json()
    assert result["metadata"]["last-column-id"] == 4
    # Client spec-id and field-id are ignored. The server assigns its own.
    assert result["metadata"]["last-partition-id"] == 1000
    assert result["metadata"]["partition-specs"][0]["spec-id"] == 0
    assert result["metadata"]["partition-specs"][0]["fields"][0]["field-id"] == 1000
    # Order id 0 is reserved for the unsorted order, so a sorted table gets 1.
    assert result["metadata"]["sort-orders"][0]["order-id"] == 1
    assert result["metadata"]["default-sort-order-id"] == 1
    assert result["metadata"]["properties"] == {"owner": "asya"}


def test_partition_spec_field_ids(started_cluster):
    ns = f"spec_ids_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])

    # field-id is optional in CreateTableRequest. The server assigns 1000 + index.
    spec = {
        "fields": [
            {"source-id": 1, "name": "id_p", "transform": "identity"},
            {"source-id": 2, "name": "name_p", "transform": "identity"},
        ]
    }
    metadata = create_table(ns, "no_ids", **{"partition-spec": spec}).json()["metadata"]
    fields = metadata["partition-specs"][0]["fields"]
    assert [field["field-id"] for field in fields] == [1000, 1001]
    assert metadata["last-partition-id"] == 1001

    # Explicit field-ids are ignored, like the Java reference catalog does on create.
    # This also makes duplicate ids impossible.
    spec = {
        "fields": [
            {"source-id": 1, "field-id": 1005, "name": "id_p", "transform": "identity"},
            {"source-id": 2, "field-id": 1005, "name": "name_p", "transform": "identity"},
        ]
    }
    metadata = create_table(ns, "client_ids", **{"partition-spec": spec}).json()["metadata"]
    fields = metadata["partition-specs"][0]["fields"]
    assert [field["field-id"] for field in fields] == [1000, 1001]
    assert metadata["last-partition-id"] == 1001


def test_table_location(started_cluster):
    ns = f"location_{uuid.uuid4().hex[:8]}"
    ns_location = f"{BASE_LOCATION}/custom/{ns}"
    create_namespace([ns], properties={"location": ns_location + "/"})

    result = create_table(ns, "events").json()
    table_uuid = result["metadata"]["table-uuid"]
    assert result["metadata"]["location"] == f"{ns_location}/{TABLES_DIRECTORY}/{table_uuid}"
    cluster.minio_client.stat_object(BUCKET, metadata_key(result["metadata-location"]))

    # A client-chosen location is used as given, without the trailing slash.
    explicit_location = f"{BASE_LOCATION}/explicit/{ns}"
    result = create_table(ns, "explicit", location=explicit_location + "/").json()
    assert result["metadata"]["location"] == explicit_location
    assert result["metadata-location"].startswith(explicit_location + "/metadata/")
    cluster.minio_client.stat_object(BUCKET, metadata_key(result["metadata-location"]))

    # Creating the same table again reports the name conflict, not the overlap with its own location.
    response = create_table(ns, "explicit", location=explicit_location, expected_code=409)
    assert_error_shape(response, "TableAlreadyExistsException")

    # The overlap check covers client-chosen locations too.
    response = create_table(ns, "inside", location=f"{explicit_location}/data", expected_code=400)
    assert_error_shape(response, "BadRequestException")
    assert "overlaps location" in response.json()["error"]["message"]
    assert not table_exists(ns, "inside")

    # Directories under the reserved component belong to the catalog.
    for reserved in [f"{explicit_location}/{TABLES_DIRECTORY}/x", f"{BASE_LOCATION}/{TABLES_DIRECTORY}/{table_uuid}/data"]:
        response = create_table(ns, "reserved", location=reserved, expected_code=400)
        assert_error_shape(response, "BadRequestException")
        assert "reserved path component" in response.json()["error"]["message"]
    assert not table_exists(ns, "reserved")

    # The server has credentials for one bucket only.
    response = create_table(ns, "foreign", location=f"s3://other-bucket/{ns}", expected_code=400)
    assert_error_shape(response, "BadRequestException")
    assert not table_exists(ns, "foreign")

    # A table stays inside the base location of its warehouse.
    response = create_table(ns, "outside", location=f"s3://{BUCKET}/outside/{ns}", expected_code=400)
    assert "is outside base location" in response.json()["error"]["message"]


def test_table_location_overlap(started_cluster):
    ns = f"overlap_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    parent = f"{BASE_LOCATION}/overlap/{ns}"
    outer = create_table(ns, "outer", location=f"{parent}/outer").json()["metadata"]["location"]

    def assert_refused(table, location):
        response = create_table(ns, table, location=location, expected_code=400)
        assert_error_shape(response, "BadRequestException")
        assert f"Location {location} overlaps location {outer}" in response.json()["error"]["message"]
        assert not table_exists(ns, table)

    # Inside `outer`.
    assert_refused("inner", f"{outer}/data")

    # Equal to `outer`.
    assert_refused("twin", outer)

    # Above `outer`.
    assert_refused("above", parent)

    # The refused tables wrote nothing.
    assert list(cluster.minio_client.list_objects(BUCKET, metadata_key(outer) + "/data/")) == []
    assert list(cluster.minio_client.list_objects(BUCKET, metadata_key(parent) + "/metadata/")) == []

    # Next to `outer`, under the same parent. Allowed.
    create_table(ns, "sibling", location=f"{parent}/sibling")

    # Same string prefix as `outer`, but another directory. Allowed.
    create_table(ns, "same_prefix", location=f"{outer}_x")

    # Other spellings of `outer` for clients that normalize paths.
    name = outer.rsplit("/", 1)[1]

    def assert_bad_segment(table, location):
        response = create_table(ns, table, location=location, expected_code=400)
        assert_error_shape(response, "BadRequestException")
        assert "path segment" in response.json()["error"]["message"]

    assert_bad_segment("double_slash", f"{parent}//{name}/data")
    assert_bad_segment("dot", f"{parent}/./{name}")
    assert_bad_segment("dot_dot", f"{parent}/x/../{name}")


def test_table_location_overlap_concurrent(started_cluster):
    ns = f"overlap_concurrent_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "anchor")
    parent = f"{BASE_LOCATION}/overlap/{ns}"
    locations = {"outer": f"{parent}/race", "inner": f"{parent}/race/inner"}

    # Both creates pass the overlap scan when they start together. One wins the Keeper transaction.
    # The other hits the version check on `locations`, scans again, and is refused.
    def create(table):
        return requests.post(
            catalog_url(tables_url(ns)),
            json={"name": table, "schema": DEFAULT_SCHEMA, "location": locations[table]},
        )

    with ThreadPoolExecutor(max_workers=2) as executor:
        responses = dict(zip(locations, executor.map(create, locations)))
    codes = {table: response.status_code for table, response in responses.items()}
    assert sorted(codes.values()) == [200, 400], codes

    winner = next(table for table, code in codes.items() if code == 200)
    loser = next(table for table, code in codes.items() if code == 400)
    assert_error_shape(responses[loser], "BadRequestException")
    assert f"overlaps location {locations[winner]}" in responses[loser].json()["error"]["message"]

    assert sorted(list_tables(ns)) == sorted(["anchor", winner])
    zk = get_keeper()
    assert zk.exists(location_node(locations[winner]))
    assert not zk.exists(location_node(locations[loser]))

    # Only the winner's metadata file is left under the shared root.
    objects = cluster.minio_client.list_objects(BUCKET, metadata_key(locations["outer"]) + "/", recursive=True)
    keys = [obj.object_name for obj in objects]
    assert keys and all(key.startswith(metadata_key(locations[winner]) + "/metadata/") for key in keys), keys


def test_metadata_compression(started_cluster):
    ns = f"compression_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])

    # The codec comes from the standard table property. The spec spells gzip as `gz` in the file name.
    result = create_table(ns, "zipped", properties={"write.metadata.compression-codec": "gzip"}).json()
    table_uuid = result["metadata"]["table-uuid"]
    assert result["metadata-location"] == (
        f"{result['metadata']['location']}/metadata/v1-{table_uuid}.gz.metadata.json"
    )
    assert result["metadata"]["properties"] == {"write.metadata.compression-codec": "gzip"}
    raw = cluster.minio_client.get_object(BUCKET, metadata_key(result["metadata-location"])).read()
    assert json.loads(gzip.decompress(raw))["table-uuid"] == table_uuid
    # Loading reads the file back, so the server must decompress it.
    assert catalog_request("GET", tables_url(ns, "zipped")).json() == result

    # An explicit `none` is the default: plain file, plain name.
    result = create_table(ns, "plain", properties={"write.metadata.compression-codec": "none"}).json()
    assert result["metadata-location"].endswith(f"v1-{result['metadata']['table-uuid']}.metadata.json")
    raw = cluster.minio_client.get_object(BUCKET, metadata_key(result["metadata-location"])).read()
    assert json.loads(raw)["table-uuid"] == result["metadata"]["table-uuid"]

    # Only the two codecs of the spec. A `zstd` file could not be opened by other engines.
    response = create_table(ns, "bogus", properties={"write.metadata.compression-codec": "zstd"}, expected_code=400)
    assert_error_shape(response, "BadRequestException")
    assert not table_exists(ns, "bogus")


def test_list_and_exists_and_drop(started_cluster):
    ns = f"listing_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    assert list_tables(ns) == []

    create_table(ns, "b_table")
    result = create_table(ns, "a_table").json()
    response = catalog_request("GET", tables_url(ns))
    assert response.json()["identifiers"] == [
        {"namespace": [ns], "name": "a_table"},
        {"namespace": [ns], "name": "b_table"},
    ]
    assert table_exists(ns, "a_table")
    assert not table_exists(ns, "c_table")

    # Purge must delete the data files too, which is not implemented, so the flag is refused rather than ignored.
    response = catalog_request(
        "DELETE", tables_url(ns, "a_table"), params={"purgeRequested": "true"}, expected_code=400
    )
    assert_error_shape(response, "BadRequestException")
    assert table_exists(ns, "a_table")

    drop_table(ns, "a_table")
    assert not table_exists(ns, "a_table")
    assert list_tables(ns) == ["b_table"]
    # Files stay on object storage.
    cluster.minio_client.stat_object(BUCKET, metadata_key(result["metadata-location"]))
    # Drop frees the location for other tables.
    assert not get_keeper().exists(location_node(result["metadata"]["location"]))

    response = catalog_request("GET", tables_url(ns, "a_table"), expected_code=404)
    assert_error_shape(response, "NoSuchTableException")
    response = catalog_request("GET", tables_url("missing"), expected_code=404)
    assert_error_shape(response, "NoSuchNamespaceException")


def test_malformed_create_table(started_cluster):
    ns = f"malformed_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])

    duplicate_ids = {"type": "struct", "fields": [{"id": 1, "name": "a", "type": "int"}, {"id": 1, "name": "b", "type": "int"}]}
    bad_spec = {"fields": [{"source-id": 9, "field-id": 1000, "name": "p", "transform": "identity"}]}
    unknown_type = {"type": "struct", "fields": [{"id": 1, "name": "x", "required": True, "type": "bogus"}]}
    unknown_v3_type = {"type": "struct", "fields": [{"id": 1, "name": "x", "required": False, "type": "unknown"}]}
    nested_v3_type = {"type": "struct", "fields": [{"id": 1, "name": "x", "required": False, "type": {"type": "list", "element-id": 2, "element-required": False, "element": "variant"}}]}
    numeric_type = {"type": "struct", "fields": [{"id": 1, "name": "x", "required": True, "type": 123}]}
    bad_element_type = {"type": "struct", "fields": [{"id": 1, "name": "x", "required": True, "type": {"type": "list", "element-id": 2, "element-required": True, "element": "bogus"}}]}
    bad_transform_spec = {"fields": [{"source-id": 1, "name": "p", "transform": "bogus"}]}
    bad_transform_order = {"fields": [{"source-id": 1, "transform": "bucket[x]", "direction": "asc", "null-order": "nulls-first"}]}
    bad_direction_order = {"fields": [{"source-id": 1, "transform": "identity", "direction": "up", "null-order": "nulls-first"}]}
    bad_null_order = {"fields": [{"source-id": 1, "transform": "identity", "direction": "asc", "null-order": "first"}]}
    optional_identifier = dict(DEFAULT_SCHEMA, **{"identifier-field-ids": [2]})
    bodies = [
        {"schema": DEFAULT_SCHEMA},  # no name
        {"name": "", "schema": DEFAULT_SCHEMA},
        {"name": "t"},  # no schema
        {"name": "t", "schema": duplicate_ids},
        {"name": "t", "schema": unknown_type},
        {"name": "t", "schema": unknown_v3_type},
        {"name": "t", "schema": nested_v3_type},
        {"name": "t", "schema": numeric_type},
        {"name": "t", "schema": bad_element_type},
        {"name": "t", "schema": optional_identifier},
        {"name": "t", "schema": DEFAULT_SCHEMA, "location": 42},
        {"name": "t", "schema": DEFAULT_SCHEMA, "partition-spec": bad_spec},
        {"name": "t", "schema": DEFAULT_SCHEMA, "partition-spec": {"fields": [{"source-id": 1}]}},
        {"name": "t", "schema": DEFAULT_SCHEMA, "write-order": {"fields": [{"source-id": 1}]}},
        {"name": "t", "schema": DEFAULT_SCHEMA, "partition-spec": bad_transform_spec},
        {"name": "t", "schema": DEFAULT_SCHEMA, "write-order": bad_transform_order},
        {"name": "t", "schema": DEFAULT_SCHEMA, "write-order": bad_direction_order},
        {"name": "t", "schema": DEFAULT_SCHEMA, "write-order": bad_null_order},
        {"name": "t", "schema": DEFAULT_SCHEMA, "properties": {"format-version": "4"}},
    ]
    for body in bodies:
        response = catalog_request("POST", tables_url(ns), json=body, expected_code=400)
        assert_error_shape(response, "BadRequestException")
    assert list_tables(ns) == []

    response = create_table("missing", "t", expected_code=404)
    assert_error_shape(response, "NoSuchNamespaceException")


def test_rename_table(started_cluster):
    ns = f"rename_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_namespace([ns, "other"])
    other = f"{ns}\x1fother"
    created = create_table(ns, "a").json()
    table_uuid = created["metadata"]["table-uuid"]

    # The uuid and the metadata location do not change. Nothing is written to S3.
    rename_table([ns], "a", [ns], "b")
    assert not table_exists(ns, "a")
    loaded = catalog_request("GET", tables_url(ns, "b")).json()
    assert loaded["metadata-location"] == created["metadata-location"]
    assert loaded["metadata"]["table-uuid"] == table_uuid
    assert list_metadata_files(created["metadata"]["location"]) == [
        metadata_key(created["metadata-location"])
    ]

    rename_table([ns], "b", [ns, "other"], "c")
    assert list_tables(ns) == []
    assert list_tables(other) == ["c"]

    # The moved table still accepts commits.
    committed = commit_table(
        other,
        "c",
        [{"type": "assert-ref-snapshot-id", "ref": "main"}],
        append_updates(fake_snapshot(100, 1)),
    ).json()
    assert committed["metadata"]["table-uuid"] == table_uuid
    assert committed["metadata"]["current-snapshot-id"] == 100

    response = rename_table([ns], "missing", [ns], "x", expected_code=404)
    assert_error_shape(response, "NoSuchTableException")

    response = rename_table([ns, "other"], "c", [ns, "missing"], "c", expected_code=404)
    assert_error_shape(response, "NoSuchNamespaceException")
    assert table_exists(other, "c")

    create_table(ns, "d")
    response = rename_table([ns, "other"], "c", [ns], "d", expected_code=409)
    assert_error_shape(response, "AlreadyExistsException")
    assert table_exists(other, "c")
    assert table_exists(ns, "d")

    response = rename_table([ns], "d", [ns], "d", expected_code=400)
    assert_error_shape(response, "BadRequestException")

    bodies = [
        {"source": {"namespace": [ns], "name": "d"}},  # no destination
        {"source": {"namespace": ns, "name": "d"}, "destination": {"namespace": [ns], "name": "e"}},
        {"source": {"namespace": [ns]}, "destination": {"namespace": [ns], "name": "e"}},  # no name
        {"source": {"namespace": [ns], "name": "d"}, "destination": {"namespace": [ns], "name": ""}},
    ]
    for body in bodies:
        response = catalog_request("POST", "/v1/my_warehouse/tables/rename", json=body, expected_code=400)
        assert_error_shape(response, "BadRequestException")
    assert list_tables(ns) == ["d"]
    assert list_tables(other) == ["c"]


def test_rename_keeps_commit_version(started_cluster):
    ns = f"rename_version_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    table_uuid = create_table(ns, "a").json()["metadata"]["table-uuid"]
    commit_table(ns, "a", assert_main_at(None), append_updates(fake_snapshot(100, 1)))

    # A writer that loaded the table before the rename holds Keeper version 1 of the uuid node.
    store_root = keeper_store_root()
    uuid_path = f"{store_root}/tables_by_uuid/{table_uuid}"
    assert get_keeper().get(uuid_path)[1].version == 1

    # A rename round trip does not recreate the uuid node, so the stale version still fails a commit.
    rename_table([ns], "a", [ns], "b")
    rename_table([ns], "b", [ns], "a")
    assert get_keeper().get(uuid_path)[1].version == 1
    assert json.loads(get_keeper().get(f"{store_root}/namespaces/{ns}/tables/a")[0])["uuid"] == table_uuid

    committed = commit_table(ns, "a", assert_main_at(100), append_updates(fake_snapshot(200, 2))).json()
    assert committed["metadata"]["current-snapshot-id"] == 200
    assert get_keeper().get(uuid_path)[1].version == 2


def test_report_metrics(started_cluster):
    ns = f"metrics_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "t")

    report = {"report-type": "scan-report", "table-name": "t"}
    catalog_request("POST", tables_url(ns, "t") + "/metrics", json=report, expected_code=204)

    response = catalog_request("POST", tables_url(ns, "missing") + "/metrics", json=report, expected_code=404)
    assert_error_shape(response, "NoSuchTableException")


def pyiceberg_catalog():
    return load_catalog(
        "ch",
        **{
            "uri": catalog_url(""),
            "type": "rest",
            "warehouse": "my_warehouse",
            "auth": {"type": "basic", "basic": {"username": "default", "password": ""}},
            "s3.endpoint": f"http://{cluster.minio_ip}:{cluster.minio_port}",
            "s3.access-key-id": minio_access_key,
            "s3.secret-access-key": minio_secret_key,
        },
    )


def test_pyiceberg_client(started_cluster):
    ns = f"pyiceberg_{uuid.uuid4().hex[:8]}"
    catalog = pyiceberg_catalog()

    catalog.create_namespace(ns)
    assert (ns,) in catalog.list_namespaces()

    schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType(), required=False),
    )
    table = catalog.create_table(f"{ns}.events", schema=schema)
    assert table.metadata_location.startswith(f"{BASE_LOCATION}/{TABLES_DIRECTORY}/")
    assert table.schema().as_struct() == schema.as_struct()
    assert table.current_snapshot() is None

    loaded = catalog.load_table(f"{ns}.events")
    assert loaded.metadata_location == table.metadata_location
    assert loaded.schema().as_struct() == schema.as_struct()

    assert catalog.list_tables(ns) == [(ns, "events")]
    assert catalog.table_exists(f"{ns}.events")

    # PyIceberg loads the table under the new name after the rename.
    renamed = catalog.rename_table(f"{ns}.events", f"{ns}.renamed")
    assert renamed.metadata_location == table.metadata_location
    assert catalog.list_tables(ns) == [(ns, "renamed")]

    catalog.drop_table(f"{ns}.renamed")
    assert catalog.list_tables(ns) == []
    assert not catalog.table_exists(f"{ns}.renamed")

    # The drop keeps the files, so the same metadata file can be registered again.
    registered = catalog.register_table(f"{ns}.copy", table.metadata_location)
    assert registered.metadata_location == table.metadata_location
    assert registered.schema().as_struct() == schema.as_struct()
    assert catalog.list_tables(ns) == [(ns, "copy")]

    catalog.drop_table(f"{ns}.copy")
    assert catalog.list_tables(ns) == []

    catalog.drop_namespace(ns)
    assert (ns,) not in catalog.list_namespaces()


def test_names_with_slash(started_cluster):
    # pyiceberg sends `/` inside a name as `%2F`.
    catalog = pyiceberg_catalog()
    ns = f"slash_{uuid.uuid4().hex[:8]}"
    catalog.create_namespace((ns, "x/y"))
    schema = Schema(NestedField(field_id=1, name="id", field_type=LongType(), required=True))

    for identifier in [(ns, "a/b"), (ns, "x/y", "a/b")]:
        catalog.create_table(identifier, schema=schema)
        assert catalog.table_exists(identifier)
        assert catalog.load_table(identifier).schema().as_struct() == schema.as_struct()
        assert catalog.list_tables(identifier[:-1]) == [identifier]
        catalog.drop_table(identifier)
        assert catalog.list_tables(identifier[:-1]) == []

    assert catalog.namespace_exists((ns, "x/y"))
    assert catalog.load_namespace_properties((ns, "x/y")) == {}


def test_slash_at_name_edge_does_not_retarget(started_cluster):
    # An encoded `/` at the edge of a name must not address the table without it.
    ns = f"edge_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "a")
    for name in ["a%2F", "%2Fa"]:
        response = drop_table(ns, name, expected_code=404)
        assert_error_shape(response, "NoSuchTableException")
    assert table_exists(ns, "a")


def test_unsupported_format_is_refused(started_cluster):
    zk = get_keeper()
    definition = stored_warehouse_definition("my_warehouse")
    zk.set(KEEPER_ROOT, json.dumps({**definition, "format_version": 999}).encode())
    try:
        for _ in range(2):
            response = catalog_request(
                "GET", "/v1/my_warehouse/namespaces", expected_code=500
            )
            assert_error_shape(response, "InternalServerError")
        assert node.contains_in_log("has an unsupported format version")
    finally:
        zk.set(KEEPER_ROOT, json.dumps(definition).encode())

    list_namespaces()


def test_invalid_definition_is_server_error(started_cluster):
    # A damaged definition in Keeper is not a client error.
    zk = get_keeper()
    definition = stored_warehouse_definition("my_warehouse")
    damaged = {k: v for k, v in definition.items() if k != "base_location"}
    zk.set(KEEPER_ROOT, json.dumps(damaged).encode())
    try:
        response = catalog_request(
            "GET", "/v1/my_warehouse/namespaces", expected_code=500
        )
        assert_error_shape(response, "InternalServerError")
        assert node.contains_in_log(
            "is invalid: Missing or empty string 'base_location'"
        )
    finally:
        zk.set(KEEPER_ROOT, json.dumps(definition).encode())

    list_namespaces()


def test_warehouse_discovery(started_cluster):
    # The server has no fixed list of warehouses. It looks a warehouse up in Keeper on each request.
    # So a warehouse created or deleted through the management API takes effect at once, with no restart.
    warehouse = f"fresh_{uuid.uuid4().hex[:8]}"
    config_params = {"warehouse": warehouse}
    namespaces_url = f"/v1/{warehouse}/namespaces"

    # Before the warehouse exists it is unknown.
    catalog_request("GET", "/v1/config", params=config_params, expected_code=404)

    # After the warehouse is created it is served, and tables land under its base location.
    create_warehouse(warehouse, f"s3://{BUCKET}/{warehouse}")
    response = catalog_request("GET", "/v1/config", params=config_params)
    assert response.json()["overrides"]["prefix"] == warehouse
    catalog_request("POST", namespaces_url, json={"namespace": ["ns"]})
    result = catalog_request("POST", f"{namespaces_url}/ns/tables", json={"name": "t", "schema": DEFAULT_SCHEMA}).json()
    assert result["metadata"]["location"].startswith(f"s3://{BUCKET}/{warehouse}/{TABLES_DIRECTORY}/")

    # After the warehouse is deleted it is unknown again.
    catalog_request("DELETE", f"{namespaces_url}/ns/tables/t", expected_code=204)
    catalog_request("DELETE", f"/v1/{warehouse}/namespaces/ns", expected_code=204)
    delete_warehouse(warehouse)
    catalog_request("GET", "/v1/config", params=config_params, expected_code=404)
    response = catalog_request("GET", namespaces_url, expected_code=404)
    assert_error_shape(response, "NotFoundException")


def test_warehouse_management_crud(started_cluster):
    warehouse = f"crud_{uuid.uuid4().hex[:8]}"
    base_location = f"s3://{BUCKET}/{warehouse}"
    expected = {"name": warehouse, "base_location": base_location, "credential": HIDDEN_CREDENTIAL}

    # The response and `GET` hide the secret fields and do not expose the storage format.
    assert create_warehouse(warehouse, base_location).json() == expected
    assert catalog_request("GET", f"{WAREHOUSES_URL}/{warehouse}").json() == expected
    assert expected in catalog_request("GET", WAREHOUSES_URL).json()["warehouses"]

    # Keeper holds the real secrets, so the catalog can assume the role.
    stored = stored_warehouse_definition(warehouse)
    assert stored == warehouse_definition(base_location, stored["uuid"])

    response = create_warehouse(warehouse, base_location, expected_code=409)
    assert_error_shape(response, "AlreadyExistsException")

    # Base locations of two warehouses do not overlap.
    response = create_warehouse(f"{warehouse}_inner", f"{base_location}/inner", expected_code=400)
    assert "overlaps base location" in response.json()["error"]["message"]

    delete_warehouse(warehouse)
    response = catalog_request("GET", f"{WAREHOUSES_URL}/{warehouse}", expected_code=404)
    assert_error_shape(response, "NoSuchWarehouseException")
    assert expected not in catalog_request("GET", WAREHOUSES_URL).json()["warehouses"]
    response = delete_warehouse(warehouse, expected_code=404)
    assert_error_shape(response, "NoSuchWarehouseException")


def test_warehouse_management_validation(started_cluster):
    warehouse = f"invalid_{uuid.uuid4().hex[:8]}"
    base_location = f"s3://{BUCKET}/{warehouse}"

    def bad_request(body):
        response = catalog_request("POST", WAREHOUSES_URL, json=body, expected_code=400)
        assert_error_shape(response, "BadRequestException")
        return response.json()["error"]["message"]

    valid = {"name": warehouse, "base_location": base_location, "credential": CREDENTIAL}
    for name in ["", "a/b", "a b", "a.b", "x" * 65]:
        bad_request({**valid, "name": name})
    bad_request({**valid, "base_location": f"http://{BUCKET}/{warehouse}"})  # not an s3:// URI
    bad_request({k: v for k, v in valid.items() if k != "credential"})  # no credential
    bad_request({**valid, "credential": {**CREDENTIAL, "type": "static"}})  # unsupported type
    bad_request({**valid, "credential": {"type": "aws_role"}})  # no role_arn

    # The mock STS hands out a wrong secret key when the external id is wrong. MinIO rejects the signature.
    # The server checks the role against the location before it stores anything.
    message = bad_request({**valid, "credential": {**CREDENTIAL, "external_id": "wrong"}})
    assert warehouse in message
    assert "SignatureDoesNotMatch" in message, message

    assert not get_keeper().exists(f"{KEEPER_PARENT}/{warehouse}")
    catalog_request("GET", f"{WAREHOUSES_URL}/{warehouse}", expected_code=404)


def test_warehouse_delete_refuses_with_namespaces(started_cluster):
    warehouse = f"nonempty_{uuid.uuid4().hex[:8]}"
    create_warehouse(warehouse, f"s3://{BUCKET}/{warehouse}")
    catalog_request("POST", f"/v1/{warehouse}/namespaces", json={"namespace": ["ns"]})

    response = delete_warehouse(warehouse, expected_code=409)
    assert_error_shape(response, "WarehouseNotEmptyException")
    # Nothing was removed. The warehouse still serves requests.
    assert catalog_request("GET", f"/v1/{warehouse}/namespaces").json()["namespaces"] == [["ns"]]

    catalog_request("DELETE", f"/v1/{warehouse}/namespaces/ns", expected_code=204)
    delete_warehouse(warehouse)


def test_warehouse_credential_rotation(started_cluster):
    warehouse = f"rotate_{uuid.uuid4().hex[:8]}"
    base_location = f"s3://{BUCKET}/{warehouse}"
    credential_url = f"{WAREHOUSES_URL}/{warehouse}/credential"
    create_warehouse(warehouse, base_location)
    catalog_request("POST", f"/v1/{warehouse}/namespaces", json={"namespace": ["ns"]})

    def create_table_in_warehouse(name):
        return catalog_request("POST", f"/v1/{warehouse}/namespaces/ns/tables", json={"name": name, "schema": DEFAULT_SCHEMA})

    create_table_in_warehouse("before")
    stored_before = stored_warehouse_definition(warehouse)

    # A credential that cannot access the location is refused and the stored one is kept.
    wrong = {**CREDENTIAL, "external_id": "wrong"}
    response = catalog_request("PUT", credential_url, json={"credential": wrong}, expected_code=400)
    assert_error_shape(response, "BadRequestException")
    assert stored_warehouse_definition(warehouse) == stored_before

    # The mock STS accepts a request without an external id. The new credential is used by the next
    # request, with no restart: the registry rebuilds the S3 client when the node changed.
    rotated = {k: v for k, v in CREDENTIAL.items() if k != "external_id"}
    catalog_request("PUT", credential_url, json={"credential": rotated}, expected_code=204)
    assert stored_warehouse_definition(warehouse) == {**stored_before, "credential": rotated}
    create_table_in_warehouse("after")

    response = catalog_request("PUT", f"{WAREHOUSES_URL}/missing/credential", json={"credential": CREDENTIAL}, expected_code=404)
    assert_error_shape(response, "NoSuchWarehouseException")

    for table in ["before", "after"]:
        catalog_request("DELETE", f"/v1/{warehouse}/namespaces/ns/tables/{table}", expected_code=204)
    catalog_request("DELETE", f"/v1/{warehouse}/namespaces/ns", expected_code=204)
    delete_warehouse(warehouse)


def test_warehouse_management_access(started_cluster):
    warehouse = f"access_{uuid.uuid4().hex[:8]}"
    base_location = f"s3://{BUCKET}/{warehouse}"

    # Every endpoint needs a login.
    response = create_warehouse(warehouse, base_location, auth=("default", "wrong"), expected_code=401)
    assert_error_shape(response, "NotAuthorizedException")
    response = catalog_request("GET", WAREHOUSES_URL, auth=("default", "wrong"), expected_code=401)
    assert_error_shape(response, "NotAuthorizedException")

    # Users from `users.xml` hold all grants. Changes follow `readonly` and `allow_ddl`.
    create_warehouse(warehouse, base_location)
    for user in ["readonly_user", "no_ddl_user"]:
        auth = (user, "")
        catalog_request("GET", WAREHOUSES_URL, auth=auth)
        catalog_request("GET", f"{WAREHOUSES_URL}/{warehouse}", auth=auth)
        response = create_warehouse(f"{warehouse}_2", base_location, auth=auth, expected_code=403)
        assert_error_shape(response, "ForbiddenException")
        response = catalog_request("PUT", f"{WAREHOUSES_URL}/{warehouse}/credential", json={"credential": CREDENTIAL}, auth=auth, expected_code=403)
        assert_error_shape(response, "ForbiddenException")
        response = delete_warehouse(warehouse, auth=auth, expected_code=403)
        assert_error_shape(response, "ForbiddenException")

    delete_warehouse(warehouse)


def test_warehouse_management_grants(started_cluster):
    warehouse = f"grants_{uuid.uuid4().hex[:8]}"
    base_location = f"s3://{BUCKET}/{warehouse}"
    warehouse_url = f"{WAREHOUSES_URL}/{warehouse}"
    credential_url = f"{warehouse_url}/credential"
    user = f"user_{uuid.uuid4().hex[:8]}"
    auth = (user, "")
    create_query = (
        f"CREATE ICEBERG WAREHOUSE {warehouse} SETTINGS base_location = '{base_location}', role_arn = '{CREDENTIAL['role_arn']}', "
        f"external_id = '{EXTERNAL_ID}', role_session_name = '{ROLE_SESSION_NAME}'"
    )
    drop_query = f"DROP ICEBERG WAREHOUSE {warehouse}"

    def assert_sql_denied(query):
        assert "ACCESS_DENIED" in node.query_and_get_error(query, user=user)

    def assert_rest_denied(response):
        assert_error_shape(response, "ForbiddenException")

    # A user created by SQL starts with no grants.
    node.query(f"CREATE USER {user}")
    assert_sql_denied(create_query)
    assert_rest_denied(create_warehouse(warehouse, base_location, auth=auth, expected_code=403))
    assert_rest_denied(catalog_request("GET", WAREHOUSES_URL, auth=auth, expected_code=403))
    assert_rest_denied(catalog_request("GET", warehouse_url, auth=auth, expected_code=403))

    # Each operation has its own grant.
    node.query(f"GRANT CREATE ICEBERG WAREHOUSE, SHOW ICEBERG WAREHOUSES ON *.* TO {user}")
    node.query(create_query, user=user)
    catalog_request("GET", WAREHOUSES_URL, auth=auth)
    catalog_request("GET", warehouse_url, auth=auth)
    assert_rest_denied(catalog_request("PUT", credential_url, json={"credential": CREDENTIAL}, auth=auth, expected_code=403))
    assert_sql_denied(drop_query)
    assert_rest_denied(delete_warehouse(warehouse, auth=auth, expected_code=403))

    # The group grants all four.
    node.query(f"GRANT ICEBERG WAREHOUSE ADMIN ON *.* TO {user}")
    catalog_request("PUT", credential_url, json={"credential": CREDENTIAL}, auth=auth, expected_code=204)
    node.query(drop_query, user=user)

    node.query(f"DROP USER {user}")


def test_warehouse_sql(started_cluster):
    warehouse = f"sql_{uuid.uuid4().hex[:8]}"
    base_location = f"s3://{BUCKET}/{warehouse}"
    warehouse_url = f"{WAREHOUSES_URL}/{warehouse}"
    settings = (
        f"base_location = '{base_location}', role_arn = '{CREDENTIAL['role_arn']}', "
        f"external_id = '{EXTERNAL_ID}', role_session_name = '{ROLE_SESSION_NAME}'"
    )
    create_query = f"CREATE ICEBERG WAREHOUSE {warehouse} SETTINGS {settings}"
    drop_query = f"DROP ICEBERG WAREHOUSE {warehouse}"

    # A warehouse created by SQL is served by REST. Keeper holds all four settings.
    node.query(create_query)
    catalog_request("GET", warehouse_url)
    stored = stored_warehouse_definition(warehouse)
    assert stored == warehouse_definition(base_location, stored["uuid"])

    # `IF NOT EXISTS` accepts an existing warehouse.
    assert "already exists" in node.query_and_get_error(create_query)
    node.query(f"CREATE ICEBERG WAREHOUSE IF NOT EXISTS {warehouse} SETTINGS {settings}")

    # Settings of an existing warehouse are not used. A location that overlaps another warehouse is accepted.
    node.query(
        f"CREATE ICEBERG WAREHOUSE IF NOT EXISTS {warehouse} SETTINGS base_location = '{BASE_LOCATION}', role_arn = '{CREDENTIAL['role_arn']}'"
    )
    assert stored_warehouse_definition(warehouse) == stored

    # Settings are checked.
    assert "Unknown setting" in node.query_and_get_error(f"CREATE ICEBERG WAREHOUSE other SETTINGS {settings}, foo = 'bar'")
    assert "'role_arn' is required" in node.query_and_get_error(f"CREATE ICEBERG WAREHOUSE other SETTINGS base_location = '{base_location}'")

    # A dropped warehouse is gone from REST. `IF EXISTS` accepts a missing warehouse.
    node.query(drop_query)
    catalog_request("GET", warehouse_url, expected_code=404)
    assert "does not exist" in node.query_and_get_error(drop_query)
    node.query(f"DROP ICEBERG WAREHOUSE IF EXISTS {warehouse}")


def test_bucket_root_base_location(started_cluster):
    # The warehouse of node_aux has a base location of `s3://warehouse/`.
    # Verify that for a bucket root with a trailing slash, tables land directly under the bucket, with no extra slash.
    ns = f"root_{uuid.uuid4().hex[:8]}"
    ns_url = catalog_url("/v1/my_warehouse/namespaces", node_aux)
    assert requests.post(ns_url, json={"namespace": [ns]}).status_code == 200

    tables = catalog_url(tables_url(ns), node_aux)
    result = requests.post(tables, json={"name": "events", "schema": DEFAULT_SCHEMA})
    assert result.status_code == 200, result.text
    metadata = result.json()["metadata"]
    assert metadata["location"] == f"s3://{BUCKET}/{TABLES_DIRECTORY}/{metadata['table-uuid']}"

    # A metadata file under the bucket root is inside the warehouse, so it registers again.
    metadata_location = result.json()["metadata-location"]
    assert requests.post(f"{tables}/events/unregister").status_code == 200
    register = catalog_url(f"/v1/my_warehouse/namespaces/{ns}/register", node_aux)
    result = requests.post(register, json={"name": "events2", "metadata-location": metadata_location})
    assert result.status_code == 200, result.text
    assert result.json()["metadata-location"] == metadata_location


def test_auxiliary_keeper(started_cluster):
    # node_aux stores its state in the aux Keeper, which is chrooted to /aux_root.
    url = catalog_url("/v1/my_warehouse/namespaces", node_aux)
    assert requests.post(url, json={"namespace": ["aux_ns"]}).status_code == 200
    assert ["aux_ns"] in requests.get(url).json()["namespaces"]

    zk = get_keeper()
    assert zk.exists(f"{keeper_store_root(f'/aux_root{KEEPER_PARENT}')}/namespaces/aux_ns")
    assert not zk.exists(f"{keeper_store_root()}/namespaces/aux_ns")


def test_commit_append(started_cluster):
    ns = f"commit_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    created = create_table(ns, "events").json()
    location = created["metadata"]["location"]

    # First append, the way the ClickHouse client sends it: no `snapshot-id` key means `main` must not exist yet.
    first = commit_table(
        ns,
        "events",
        [{"type": "assert-ref-snapshot-id", "ref": "main"}],
        append_updates(fake_snapshot(100, 1)),
    ).json()
    metadata = first["metadata"]
    assert first["metadata-location"].startswith(f"{location}/metadata/v2-")
    assert metadata["current-snapshot-id"] == 100
    assert metadata["refs"] == {"main": {"type": "branch", "snapshot-id": 100}}
    assert metadata["last-sequence-number"] == 1
    assert [s["snapshot-id"] for s in metadata["snapshots"]] == [100]
    assert [e["snapshot-id"] for e in metadata["snapshot-log"]] == [100]
    assert [e["metadata-file"] for e in metadata["metadata-log"]] == [
        created["metadata-location"]
    ]

    second = commit_table(
        ns,
        "events",
        assert_main_at(100),
        append_updates(fake_snapshot(200, 2)),
    ).json()
    assert second["metadata-location"].startswith(f"{location}/metadata/v3-")
    assert second["metadata"]["current-snapshot-id"] == 200
    assert [e["metadata-file"] for e in second["metadata"]["metadata-log"]] == [
        created["metadata-location"],
        first["metadata-location"],
    ]

    # Load returns the latest file, and every version is kept on storage.
    loaded = catalog_request("GET", tables_url(ns, "events")).json()
    assert loaded["metadata-location"] == second["metadata-location"]
    assert loaded["metadata"] == second["metadata"]
    assert len(list_metadata_files(location)) == 3


def test_register_and_unregister_table(started_cluster):
    ns = f"register_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    created = create_table(ns, "t").json()
    table_uuid = created["metadata"]["table-uuid"]
    location = created["metadata"]["location"]
    committed = commit_table(
        ns,
        "t",
        [{"type": "assert-ref-snapshot-id", "ref": "main"}],
        append_updates(fake_snapshot(100, 1)),
    ).json()
    loc1 = committed["metadata-location"]

    # Unregister returns the final metadata and frees the location.
    result = unregister_table(ns, "t").json()
    assert result["metadata-location"] == loc1
    assert result["metadata"]["current-snapshot-id"] == 100
    assert not table_exists(ns, "t")
    zk = get_keeper()
    assert not zk.exists(location_node(location))

    # Unregister kept the files, so the same file registers under a new name. The table keeps its uuid and history.
    registered = register_table(ns, "t2", loc1).json()
    assert registered["metadata-location"] == loc1
    assert registered["metadata"]["table-uuid"] == table_uuid
    assert_no_credentials(registered)
    assert list_tables(ns) == ["t2"]
    assert zk.exists(location_node(location))

    # The registered table accepts commits like a created one.
    second = commit_table(ns, "t2", assert_main_at(100), append_updates(fake_snapshot(200, 2))).json()
    assert second["metadata"]["current-snapshot-id"] == 200

    # Other writers omit optional fields or write null, as Iceberg Java does for the current snapshot of an empty table.
    foreign = create_table(ns, "foreign").json()
    unregister_table(ns, "foreign")
    metadata = foreign["metadata"]
    metadata["current-snapshot-id"] = None
    for key in ["properties", "snapshots", "snapshot-log", "metadata-log", "refs"]:
        del metadata[key]
    data = json.dumps(metadata).encode()
    foreign_location = f"{metadata['location']}/metadata/00000-{uuid.uuid4()}.metadata.json"
    cluster.minio_client.put_object(BUCKET, metadata_key(foreign_location), io.BytesIO(data), len(data))
    register_table(ns, "foreign", foreign_location)
    committed = commit_table(ns, "foreign", assert_main_at(None), append_updates(fake_snapshot(300, 1))).json()
    assert committed["metadata"]["current-snapshot-id"] == 300
    assert committed["metadata"]["metadata-log"][0]["metadata-file"] == foreign_location

    # Some catalogs name the metadata file with a uuid only. A commit on top of it starts at version 0.
    unregister_table(ns, "foreign")
    # An all-digit first group of a uuid reads as a version. A leading letter prevents that.
    uuid_location = f"{metadata['location']}/metadata/a{str(uuid.uuid4())[1:]}.metadata.json"
    cluster.minio_client.put_object(BUCKET, metadata_key(uuid_location), io.BytesIO(data), len(data))
    register_table(ns, "foreign", uuid_location)
    committed = commit_table(ns, "foreign", assert_main_at(None), append_updates(fake_snapshot(400, 1))).json()
    assert committed["metadata-location"].startswith(f"{metadata['location']}/metadata/v0-")

    # Old tables have the gzip suffix after `.metadata.json`.
    unregister_table(ns, "foreign")
    gzip_data = gzip.compress(data)
    gzip_location = f"{metadata['location']}/metadata/00000-{uuid.uuid4()}.metadata.json.gz"
    cluster.minio_client.put_object(BUCKET, metadata_key(gzip_location), io.BytesIO(gzip_data), len(gzip_data))
    registered = register_table(ns, "foreign", gzip_location).json()
    assert registered["metadata"]["table-uuid"] == metadata["table-uuid"]
    committed = commit_table(ns, "foreign", assert_main_at(None), append_updates(fake_snapshot(500, 1))).json()
    assert committed["metadata"]["current-snapshot-id"] == 500

    response = unregister_table(ns, "missing", expected_code=404)
    assert_error_shape(response, "NoSuchTableException")


def test_register_table_rejects_bad_requests(started_cluster):
    ns = f"register_bad_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    created = create_table(ns, "t").json()
    loc1 = created["metadata-location"]

    def assert_refused(metadata_location, message, error_type="BadRequestException", **extra):
        response = register_table(ns, "t3", metadata_location, expected_code=400, **extra)
        assert_error_shape(response, error_type)
        assert message in response.json()["error"]["message"]

    response = register_table(ns, "t", loc1, expected_code=409)
    assert_error_shape(response, "TableAlreadyExistsException")

    # The metadata file must be inside the warehouse, exist, and hold Iceberg metadata.
    assert_refused(f"s3://{BUCKET}/outside/{ns}/metadata/v1.metadata.json", "is outside base location")
    assert_refused(f"{BASE_LOCATION}/{ns}/missing/metadata/v1.metadata.json", "does not exist")
    key = f"my_warehouse/{ns}/json/metadata/v1.metadata.json"
    cluster.minio_client.put_object(BUCKET, key, io.BytesIO(b'{"a": 1}'), 8)
    assert_refused(f"s3://{BUCKET}/{key}", "table-uuid")

    # Only format versions 2 and 3 are supported.
    data = json.dumps({**created["metadata"], "format-version": 1}).encode()
    key = f"my_warehouse/{ns}/v1/metadata/v1.metadata.json"
    cluster.minio_client.put_object(BUCKET, key, io.BytesIO(data), len(data))
    assert_refused(f"s3://{BUCKET}/{key}", "Only format-version 2 and 3", error_type="UnsupportedOperationException")

    # The table location in the file must be inside the warehouse and outside the reserved directory.
    for name, location, message in [
        ("outside", f"s3://{BUCKET}/outside/{ns}", "is outside base location"),
        ("reserved", f"{BASE_LOCATION}/{ns}/{TABLES_DIRECTORY}/x", "contains reserved path component"),
    ]:
        data = json.dumps({**created["metadata"], "location": location}).encode()
        key = f"my_warehouse/{ns}/{name}/metadata/v1.metadata.json"
        cluster.minio_client.put_object(BUCKET, key, io.BytesIO(data), len(data))
        assert_refused(f"s3://{BUCKET}/{key}", message)

    # Load and commit compute the table location from the metadata location, so the file must be in `<location>/metadata/`.
    data = json.dumps({**created["metadata"], "location": f"{BASE_LOCATION}/{ns}/elsewhere"}).encode()
    key = f"my_warehouse/{ns}/moved/metadata/v1.metadata.json"
    cluster.minio_client.put_object(BUCKET, key, io.BytesIO(data), len(data))
    assert_refused(f"s3://{BUCKET}/{key}", "is not in")

    # Two tables cannot share a location, so the same file cannot be registered twice.
    assert_refused(loc1, "overlaps")
    assert_refused(loc1, "overwrite is not supported", error_type="UnsupportedOperationException", overwrite=True)


def test_commit_empty(started_cluster):
    ns = f"commit_empty_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    created = create_table(ns, "events").json()
    location = created["metadata"]["location"]
    first = commit_table(ns, "events", [], append_updates(fake_snapshot(100, 1))).json()

    # Requirements are still checked.
    commit_table(ns, "events", assert_main_at(None), [], expected_code=409)

    # An empty commit returns the current state and writes nothing.
    result = commit_table(ns, "events", assert_main_at(100), []).json()
    assert result["metadata-location"] == first["metadata-location"]
    assert result["metadata"] == first["metadata"]
    assert len(list_metadata_files(location)) == 2

    loaded = catalog_request("GET", tables_url(ns, "events")).json()
    assert loaded["metadata-location"] == first["metadata-location"]
    assert len(loaded["metadata"]["metadata-log"]) == 1


def test_commit_rejected(started_cluster):
    ns = f"commit_rejected_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    created = create_table(ns, "events").json()
    location = created["metadata"]["location"]
    commit_table(ns, "events", assert_main_at(None), append_updates(fake_snapshot(100, 1)))

    conflicts = [
        [{"type": "assert-table-uuid", "uuid": str(uuid.uuid4())}],
        [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": None}],
        [{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 999}],
        [{"type": "assert-current-schema-id", "current-schema-id": 5}],
        [{"type": "assert-create"}],
    ]
    conflicts_query = "SELECT sum(value) FROM system.events WHERE event = 'IcebergRESTCatalogCommitConflicts'"
    conflicts_before = int(node.query(conflicts_query))
    for requirements in conflicts:
        response = commit_table(ns, "events", requirements, [], expected_code=409)
        assert_error_shape(response, "CommitFailedException")
    assert int(node.query(conflicts_query)) == conflicts_before + len(conflicts)

    bad_updates = [
        ({"action": "no-such-action"}, "BadRequestException"),
        ({"action": "add-spec", "spec": {"fields": []}}, "UnsupportedOperationException"),
        # Snapshot id 100 is taken.
        ({"action": "add-snapshot", "snapshot": fake_snapshot(100, 2)}, "BadRequestException"),
        # Optional snapshot fields keep their spec types.
        ({"action": "add-snapshot", "snapshot": fake_snapshot(101, 2) | {"schema-id": "bad"}}, "BadRequestException"),
        ({"action": "add-snapshot", "snapshot": fake_snapshot(101, 2) | {"parent-snapshot-id": "100"}}, "BadRequestException"),
        ({"action": "add-snapshot", "snapshot": fake_snapshot(101, 2) | {"summary": {"operation": "append", "added-records": 10}}}, "BadRequestException"),
        # Snapshot 5 does not exist.
        ({"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 5}, "BadRequestException"),
        # Retention settings must be positive integers.
        ({"action": "set-snapshot-ref", "ref-name": "dev", "type": "branch", "snapshot-id": 100, "min-snapshots-to-keep": 0}, "BadRequestException"),
        ({"action": "set-snapshot-ref", "ref-name": "dev", "type": "branch", "snapshot-id": 100, "max-ref-age-ms": "soon"}, "BadRequestException"),
        # Tags carry only max-ref-age-ms.
        ({"action": "set-snapshot-ref", "ref-name": "v1", "type": "tag", "snapshot-id": 100, "max-snapshot-age-ms": 1000}, "BadRequestException"),
    ]
    before = catalog_request("GET", tables_url(ns, "events")).json()
    for update, expected_type in bad_updates:
        response = commit_table(ns, "events", [], [update], expected_code=400)
        assert_error_shape(response, expected_type)

    # Rejected updates leave the metadata pointer and its content untouched.
    after = catalog_request("GET", tables_url(ns, "events")).json()
    assert after["metadata-location"] == before["metadata-location"]
    assert after["metadata"] == before["metadata"]

    # Sequence number 1 is not greater than the current one, so another commit landed first.
    stale = {"action": "add-snapshot", "snapshot": fake_snapshot(101, 1)}
    response = commit_table(ns, "events", [], [stale], expected_code=409)
    assert_error_shape(response, "CommitFailedException")

    response = commit_table(ns, "events", [{"type": "assert-something-else"}], [], expected_code=400)
    assert_error_shape(response, "BadRequestException")

    response = catalog_request(
        "POST", tables_url(ns, "events"), json={"updates": []}, expected_code=400
    )
    assert_error_shape(response, "BadRequestException")
    response = commit_table(ns, "missing", [], [], expected_code=404)
    assert_error_shape(response, "NoSuchTableException")

    # Rejected commits leave no files behind: create plus one successful commit.
    assert len(list_metadata_files(location)) == 2
    assert catalog_request("GET", tables_url(ns, "events")).json()["metadata"]["current-snapshot-id"] == 100


def test_commit_properties_and_refs(started_cluster):
    ns = f"commit_props_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "events", properties={"owner": "alice"})

    metadata = commit_table(
        ns,
        "events",
        [],
        [
            {"action": "set-properties", "updates": {"team": "data", "owner": "bob"}},
            {"action": "remove-properties", "removals": ["team", "unknown"]},
        ],
    ).json()["metadata"]
    assert metadata["properties"] == {"owner": "bob"}

    commit_table(ns, "events", [], append_updates(fake_snapshot(100, 1)))
    metadata = commit_table(
        ns,
        "events",
        [],
        [{"action": "set-snapshot-ref", "ref-name": "v1", "type": "tag", "snapshot-id": 100, "max-ref-age-ms": 1000}],
    ).json()["metadata"]
    assert metadata["refs"]["v1"] == {"type": "tag", "snapshot-id": 100, "max-ref-age-ms": 1000}
    assert metadata["current-snapshot-id"] == 100

    metadata = commit_table(
        ns,
        "events",
        [],
        [
            {"action": "remove-snapshot-ref", "ref-name": "v1"},
            {"action": "remove-snapshot-ref", "ref-name": "main"},
        ],
    ).json()["metadata"]
    assert metadata["refs"] == {}
    assert metadata["current-snapshot-id"] == -1
    assert len(metadata["snapshots"]) == 1


def test_commit_concurrent(started_cluster):
    ns = f"commit_concurrent_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    location = create_table(ns, "events").json()["metadata"]["location"]

    # Both writers expect no `main`. One wins. The other fails the requirement or, in a real race, the Keeper version check.
    def commit(snapshot_id):
        return requests.post(
            catalog_url(tables_url(ns, "events")),
            json={
                "requirements": assert_main_at(None),
                "updates": append_updates(fake_snapshot(snapshot_id, 1)),
            },
        ).status_code

    with ThreadPoolExecutor(max_workers=2) as executor:
        codes = sorted(executor.map(commit, [100, 200]))
    assert codes == [200, 409]
    assert len(list_metadata_files(location)) == 2


def test_commit_transaction(started_cluster):
    ns = f"transaction_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    locations = {t: create_table(ns, t).json()["metadata"]["location"] for t in ["a", "b"]}

    # Both tables move in one commit. The response has no body, unlike a single-table commit.
    response = commit_transaction(
        [
            table_change(ns, "a", assert_main_at(None), append_updates(fake_snapshot(100, 1))),
            table_change(ns, "b", assert_main_at(None), append_updates(fake_snapshot(200, 1))),
        ]
    )
    assert response.text == ""
    committed_locations = {}
    for table, snapshot_id in [("a", 100), ("b", 200)]:
        loaded = load_table(ns, table)
        assert loaded["metadata-location"].startswith(f"{locations[table]}/metadata/v2-")
        assert loaded["metadata"]["current-snapshot-id"] == snapshot_id
        assert len(list_metadata_files(locations[table])) == 2
        committed_locations[table] = loaded["metadata-location"]

    # A failed requirement on the second table rejects the whole transaction. No file is written for either table.
    response = commit_transaction(
        [
            table_change(ns, "a", assert_main_at(100), append_updates(fake_snapshot(101, 2))),
            table_change(ns, "b", assert_main_at(999), append_updates(fake_snapshot(201, 2))),
        ],
        expected_code=409,
    )
    assert_error_shape(response, "CommitFailedException")
    for table in ["a", "b"]:
        assert load_table(ns, table)["metadata-location"] == committed_locations[table]
        assert len(list_metadata_files(locations[table])) == 2

    # A table with empty updates only has its requirements checked. Its pointer and files stay.
    files_of_a = list_metadata_files(locations["a"])
    commit_transaction(
        [
            table_change(ns, "a", assert_main_at(100), []),
            table_change(ns, "b", assert_main_at(200), append_updates(fake_snapshot(201, 2))),
        ]
    )
    assert load_table(ns, "a")["metadata-location"] == committed_locations["a"]
    assert list_metadata_files(locations["a"]) == files_of_a
    assert load_table(ns, "b")["metadata"]["current-snapshot-id"] == 201

    # An empty transaction is a no-op.
    commit_transaction([])


def test_commit_transaction_rejects_bad_request(started_cluster):
    ns = f"transaction_bad_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "a")
    location = load_table(ns, "a")["metadata-location"]
    change_a = table_change(ns, "a", assert_main_at(None), append_updates(fake_snapshot(1, 1)))

    # A missing table fails the transaction before anything is written.
    response = commit_transaction(
        [change_a, table_change(ns, "missing", [], append_updates(fake_snapshot(1, 1)))],
        expected_code=404,
    )
    assert_error_shape(response, "NoSuchTableException")
    assert load_table(ns, "a")["metadata-location"] == location

    # Each table may appear once.
    response = commit_transaction([change_a, change_a], expected_code=400)
    assert_error_shape(response, "BadRequestException")
    assert "more than once" in response.json()["error"]["message"]

    # A staged create cannot be committed through a transaction.
    response = commit_transaction(
        [table_change(ns, "a", [{"type": "assert-create"}], [])], expected_code=400
    )
    assert_error_shape(response, "UnsupportedOperationException")

    # `table-changes` must be an array.
    response = catalog_request(
        "POST",
        "/v1/my_warehouse/transactions/commit",
        json={"table-changes": {}},
        expected_code=400,
    )
    assert_error_shape(response, "BadRequestException")


def test_pyiceberg_append(started_cluster):
    ns = f"pyiceberg_append_{uuid.uuid4().hex[:8]}"
    catalog = load_pyiceberg_catalog()
    catalog.create_namespace(ns)
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType(), required=False),
    )
    table = catalog.create_table(f"{ns}.events", schema=schema)

    rows = pa.Table.from_pylist(
        [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}],
        schema=pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("name", pa.string())]),
    )
    table.append(rows)
    table.append(rows)
    assert len(table.metadata.snapshots) == 2
    assert table.scan().to_arrow().num_rows == 4

    table.transaction().set_properties(owner="alice").commit_transaction()
    assert catalog.load_table(f"{ns}.events").properties["owner"] == "alice"

    # Add a column, then a row that has it. The four rows from before read the new column as null.
    with table.update_schema() as update:
        update.add_column("age", LongType())
    table.append(pa.Table.from_pylist([{"id": 3, "name": "c", "age": 30}], schema=table.schema().as_arrow()))
    ages = table.scan().to_arrow().sort_by("id").column("age").to_pylist()
    assert ages == [None, None, None, None, 30]

    # A list column has two field ids: one for the column, and one for its element. PyIceberg assigns 4 and 5.
    with table.update_schema() as update:
        update.add_column("tags", ListType(element_id=0, element_type=StringType(), element_required=False))
    assert catalog.load_table(f"{ns}.events").metadata.last_column_id == 5


def test_pyiceberg_transaction_history(started_cluster):
    ns = f"pyiceberg_txn_{uuid.uuid4().hex[:8]}"
    catalog = load_pyiceberg_catalog()
    catalog.create_namespace(ns)
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType(), required=False),
    )
    table = catalog.create_table(f"{ns}.events", schema=schema)
    rows = pa.Table.from_pylist(
        [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}],
        schema=pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("name", pa.string())]),
    )
    table.append(rows)

    # Two appends in one transaction are one commit. Only the final snapshot was ever current.
    with table.transaction() as txn:
        txn.append(rows)
        txn.append(rows)
    table = catalog.load_table(f"{ns}.events")
    assert len(table.metadata.snapshots) == 3
    assert [e.snapshot_id for e in table.metadata.snapshot_log] == [
        table.metadata.snapshots[0].snapshot_id,
        table.metadata.snapshots[2].snapshot_id,
    ]

    # A timestamp read at the commit time sees both appends of the transaction.
    node.query(create_database_query())
    try:
        commit_ms = table.metadata.snapshot_log[-1].timestamp_ms
        query = f"SELECT count() FROM rest_tables_db.`{ns}.events` SETTINGS iceberg_timestamp_ms = {commit_ms}"
        assert node.query(query) == "6\n"
    finally:
        node.query("DROP DATABASE IF EXISTS rest_tables_db")


def test_clickhouse_insert(started_cluster):
    ns = f"chinsert_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "events")
    table = f"rest_tables_db.`{ns}.events`"

    node.query(create_database_query())
    try:
        insert = f"INSERT INTO {table} SETTINGS allow_insert_into_iceberg = 1 VALUES (1, 'a'), (2, 'b')"
        node.query(insert)
        node.query(insert)
        assert node.query(f"SELECT count() FROM {table}") == "4\n"

        # Parallel inserts hit 409 on the catalog and retry.
        with ThreadPoolExecutor(max_workers=4) as executor:
            list(executor.map(lambda _: node.query(insert), range(4)))
        assert node.query(f"SELECT count() FROM {table}") == "12\n"

        # pyiceberg reads what ClickHouse wrote.
        pyiceberg_table = load_pyiceberg_catalog().load_table(f"{ns}.events")
        assert pyiceberg_table.scan().to_arrow().num_rows == 12
    finally:
        node.query("DROP DATABASE IF EXISTS rest_tables_db")


def test_commit_remove_snapshots(started_cluster):
    ns = f"commit_remove_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "events")
    for snapshot_id, sequence_number in [(100, 1), (200, 2), (300, 3)]:
        commit_table(ns, "events", [], append_updates(fake_snapshot(snapshot_id, sequence_number)))
    tag = {"action": "set-snapshot-ref", "ref-name": "v1", "type": "tag", "snapshot-id": 200}
    commit_table(ns, "events", [], [tag])

    # A ref keeps its snapshot.
    for snapshot_id in [200, 300]:
        update = {"action": "remove-snapshots", "snapshot-ids": [100, snapshot_id]}
        response = commit_table(ns, "events", [], [update], expected_code=400)
        assert_error_shape(response, "BadRequestException")
    response = commit_table(ns, "events", [], [{"action": "remove-snapshots", "snapshot-ids": ["100"]}], expected_code=400)
    assert_error_shape(response, "BadRequestException")

    # The ref goes first, in the same commit, as expiration sends it. Snapshot 999 does not exist.
    metadata = commit_table(
        ns,
        "events",
        assert_main_at(300),
        [
            {"action": "remove-snapshot-ref", "ref-name": "v1"},
            {"action": "remove-snapshots", "snapshot-ids": [200]},
            {"action": "remove-snapshots", "snapshot-ids": [999]},
        ],
    ).json()["metadata"]
    assert [s["snapshot-id"] for s in metadata["snapshots"]] == [100, 300]
    assert metadata["refs"] == {"main": {"type": "branch", "snapshot-id": 300}}
    assert metadata["current-snapshot-id"] == 300
    assert metadata["last-sequence-number"] == 3
    # History before the removed snapshot goes too.
    assert [e["snapshot-id"] for e in metadata["snapshot-log"]] == [300]

    # A commit can append and remove the previous snapshots at once.
    updates = append_updates(fake_snapshot(400, 4)) + [{"action": "remove-snapshots", "snapshot-ids": [100, 300]}]
    metadata = commit_table(ns, "events", assert_main_at(300), updates).json()["metadata"]
    assert [s["snapshot-id"] for s in metadata["snapshots"]] == [400]
    assert [e["snapshot-id"] for e in metadata["snapshot-log"]] == [400]
    assert metadata["current-snapshot-id"] == 400


def test_clickhouse_expire_snapshots(started_cluster):
    ns = f"chexpire_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "events")
    table = f"rest_tables_db.`{ns}.events`"

    node.query(create_database_query())
    try:
        for _ in range(3):
            node.query(f"INSERT INTO {table} SETTINGS allow_insert_into_iceberg = 1 VALUES (1, 'a')")
        snapshots = load_table(ns, "events")["metadata"]["snapshots"]
        assert len(snapshots) == 3

        expired = ", ".join(str(s["snapshot-id"]) for s in snapshots[:2])
        node.query(
            f"ALTER TABLE {table} EXECUTE expire_snapshots(snapshot_ids = [{expired}])",
            settings={"allow_insert_into_iceberg": 1, "allow_expire_snapshots": 1},
        )

        metadata = load_table(ns, "events")["metadata"]
        assert [s["snapshot-id"] for s in metadata["snapshots"]] == [snapshots[2]["snapshot-id"]]
        assert metadata["current-snapshot-id"] == snapshots[2]["snapshot-id"]
        assert node.query(f"SELECT count() FROM {table}") == "3\n"
    finally:
        node.query("DROP DATABASE IF EXISTS rest_tables_db")


def test_commit_schema_evolution(started_cluster):
    ns = f"commit_schema_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "events")

    # The table starts with schema 0. It has columns `id` and `name`, with field ids 1 and 2.
    old_schema = load_table(ns, "events")["metadata"]["schemas"][0]
    id_column, name_column = old_schema["fields"]
    age = {"id": 3, "name": "age", "required": False, "type": "int"}

    def schema_of(*columns):
        return old_schema | {"fields": list(columns)}

    def add_schema(schema):
        return {"action": "add-schema", "schema": schema}

    def set_current_schema(schema_id):
        return {"action": "set-current-schema", "schema-id": schema_id}

    # Adds a schema and makes it current.
    def commit_schema(schema, table="events", expected_code=200):
        return commit_table(ns, table, [], [add_schema(schema), set_current_schema(-1)], expected_code=expected_code)

    def assert_schema_rejected(schema, table="events"):
        response = commit_schema(schema, table, expected_code=400)
        assert_error_shape(response, "BadRequestException")

    # Returns (current-schema-id, ids of all schemas, last-column-id).
    def schema_state():
        metadata = load_table(ns, "events")["metadata"]
        schema_ids = [schema["schema-id"] for schema in metadata["schemas"]]
        return metadata["current-schema-id"], schema_ids, metadata["last-column-id"]

    assert schema_state() == (0, [0], 2)

    # Add column `age`. The catalog assigns schema id 1 and ignores the id from the client.
    commit_schema(schema_of(id_column, name_column, age) | {"schema-id": 7})
    assert schema_state() == (1, [0, 1], 3)

    # Widen `age` from `int` to `long`.
    commit_schema(schema_of(id_column, name_column, age | {"type": "long"}))
    assert schema_state() == (2, [0, 1, 2], 3)

    # Send the old schema again. The table already has it, so `-1` has no schema to refer to.
    assert_schema_rejected(old_schema)

    # Schema 1 has `age` as `int`. Data files can store `age` as `long` now, so schema 1 cannot become current again.
    response = commit_table(ns, "events", [], [set_current_schema(1)], expected_code=400)
    assert_error_shape(response, "BadRequestException")
    assert schema_state() == (2, [0, 1, 2], 3)

    # Select the old schema by its id. The catalog does not add it again, and `last-column-id` does not decrease.
    commit_table(ns, "events", [], [add_schema(old_schema), set_current_schema(0)])
    assert schema_state() == (0, [0, 1, 2], 3)

    # Schema 1 would bring `age` back as `int`. Schema 2 has `age` as `long`, so data files can store it as `long`.
    response = commit_table(ns, "events", [], [set_current_schema(1)], expected_code=400)
    assert_error_shape(response, "BadRequestException")

    # Invalid schemas. The current schema has `id` and `name`, and `last-column-id` is 3.
    # Field id 1 is used twice.
    assert_schema_rejected(schema_of(id_column, name_column, age | {"id": 1}))
    # Data files store `name` as a string.
    assert_schema_rejected(schema_of(id_column, name_column | {"type": "int"}))
    # Field id 3 belonged to `age`.
    assert_schema_rejected(schema_of(id_column, name_column, age | {"name": "height"}))
    # Existing rows have no value for a new column, so it cannot be required.
    assert_schema_rejected(schema_of(id_column, name_column, age | {"id": 4, "required": True}))
    # Existing rows can have null in `name`, so it cannot become required.
    assert_schema_rejected(schema_of(id_column, name_column | {"required": True}))
    # Data files store `name` at the top level, so it cannot move into a new struct.
    struct_with_name = {"id": 4, "name": "s", "required": False, "type": {"type": "struct", "fields": [name_column]}}
    assert_schema_rejected(schema_of(id_column, struct_with_name))
    # Readers use `initial-default` for existing rows, so a default changes values of `name` in rows already written.
    assert_schema_rejected(schema_of(id_column, name_column | {"initial-default": "x"}))
    assert_schema_rejected(schema_of(id_column, name_column | {"write-default": "x"}))

    # Add list column `tags`. Its elements have field id 5.
    tags_type = {"type": "list", "element-id": 5, "element-required": False, "element": "string"}
    tags = {"id": 4, "name": "tags", "required": False, "type": tags_type}
    # Add the schema in one commit and select it by its id in the next commit.
    commit_table(ns, "events", [], [add_schema(schema_of(id_column, name_column, tags))])
    assert schema_state() == (0, [0, 1, 2, 3], 5)
    commit_table(ns, "events", [], [set_current_schema(3)])
    assert schema_state() == (3, [0, 1, 2, 3], 5)
    # Data files store elements of `tags` with field id 5, so the elements cannot get field id 6.
    assert_schema_rejected(schema_of(id_column, name_column, tags | {"type": tags_type | {"element-id": 6}}))

    # Invalid schema ids. `-1` needs a schema added in the same commit, and schema 5 does not exist.
    for schema_id in [-1, 5]:
        response = commit_table(ns, "events", [], [set_current_schema(schema_id)], expected_code=400)
        assert_error_shape(response, "BadRequestException")

    # Add map column `points`. Its key is a struct with columns `a` and `b`.
    point_a = {"id": 9, "name": "a", "required": True, "type": "int"}
    point_b = {"id": 10, "name": "b", "required": True, "type": "int"}
    point_c = {"id": 11, "name": "c", "required": False, "type": "int"}

    def points_with_key(*key_columns):
        key = {"type": "struct", "fields": list(key_columns)}
        points_type = {"type": "map", "key-id": 7, "key": key, "value-id": 8, "value": "string", "value-required": False}
        return {"id": 6, "name": "points", "required": False, "type": points_type}

    commit_schema(schema_of(id_column, name_column, tags, points_with_key(point_a, point_b)))
    # Data files store whole key of `points`, so the key cannot lose, get or change a column.
    assert_schema_rejected(schema_of(id_column, name_column, tags, points_with_key(point_a)))
    assert_schema_rejected(schema_of(id_column, name_column, tags, points_with_key(point_a, point_b, point_c)))
    assert_schema_rejected(schema_of(id_column, name_column, tags, points_with_key(point_a, point_b | {"type": "long"})))
    # A schema without `points` is valid. The key goes away with its map.
    commit_schema(schema_of(id_column, tags))

    # Column `id` has field id 1. One table is partitioned by `id`, and one table is sorted by `id`.
    partition_by_id = {"fields": [{"source-id": 1, "name": "id_p", "transform": "identity"}]}
    sort_by_id = {"fields": [{"source-id": 1, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}]}
    create_table(ns, "partitioned", **{"partition-spec": partition_by_id})
    create_table(ns, "sorted", **{"write-order": sort_by_id})

    # Both tables still use `id`, so the catalog rejects a schema without `id`.
    assert_schema_rejected(schema_of(name_column), "partitioned")
    assert_schema_rejected(schema_of(name_column), "sorted")


def test_clickhouse_add_column(started_cluster):
    ns = f"chalter_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "events")
    table = f"rest_tables_db.`{ns}.events`"
    settings = {"allow_insert_into_iceberg": 1}

    node.query(create_database_query())
    try:
        node.query(f"INSERT INTO {table} VALUES (1, 'a')", settings=settings)
        node.query(f"ALTER TABLE {table} ADD COLUMN age Nullable(Int32)", settings=settings)
        node.query(f"INSERT INTO {table} VALUES (2, 'b', 20)", settings=settings)

        # The row from before the alter reads the new column as NULL.
        assert node.query(f"SELECT id, name, age FROM {table} ORDER BY id") == "1\ta\t\\N\n2\tb\t20\n"

        # ClickHouse cannot add a column of a complex type, or change a column to a complex type.
        error = node.query_and_get_error(f"ALTER TABLE {table} ADD COLUMN tags Array(String)", settings=settings)
        assert "BAD_ARGUMENTS" in error
        error = node.query_and_get_error(f"ALTER TABLE {table} MODIFY COLUMN name Array(String)", settings=settings)
        assert "BAD_ARGUMENTS" in error
    finally:
        node.query("DROP DATABASE IF EXISTS rest_tables_db")


def test_clickhouse_create_table(started_cluster):
    ns = f"chcreate_{uuid.uuid4().hex[:8]}"
    ns_location = f"{BASE_LOCATION}/{ns}"
    # The ClickHouse client sends no location. The catalog builds it from the namespace location.
    create_namespace([ns], properties={"location": ns_location})
    table = f"rest_tables_db.`{ns}.events`"

    node.query(create_database_query())
    try:
        node.query(
            f"CREATE TABLE {table} (id Int64, name String) ENGINE = Iceberg",
            settings={"allow_experimental_database_iceberg": 1},
        )
        metadata = catalog_request("GET", tables_url(ns, "events")).json()["metadata"]
        location = metadata["location"]
        assert location == f"{ns_location}/{TABLES_DIRECTORY}/{metadata['table-uuid']}"
        zk = get_keeper()
        assert zk.exists(location_node(location))

        node.query(f"INSERT INTO {table} SETTINGS allow_insert_into_iceberg = 1 VALUES (1, 'a'), (2, 'b')")
        assert node.query(f"SELECT * FROM {table} ORDER BY id") == "1\ta\n2\tb\n"
        pyiceberg_table = load_pyiceberg_catalog().load_table(f"{ns}.events")
        assert pyiceberg_table.scan().to_arrow().num_rows == 2

        node.query(f"DROP TABLE {table}")
        assert not table_exists(ns, "events")
        assert not zk.exists(location_node(location))
    finally:
        node.query("DROP DATABASE IF EXISTS rest_tables_db")


def test_format_version_3_row_lineage(started_cluster):
    ns = f"v3_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])

    metadata = create_table(ns, "events", properties={"format-version": "3"}).json()["metadata"]
    assert metadata["format-version"] == 3
    assert metadata["next-row-id"] == 0

    # Each append moves `next-row-id` past its rows.
    first = commit_table(ns, "events", assert_main_at(None), append_updates(fake_v3_snapshot(100, 1, 0, 5))).json()
    assert first["metadata"]["next-row-id"] == 5
    second = commit_table(ns, "events", assert_main_at(100), append_updates(fake_v3_snapshot(200, 2, 5, 2))).json()
    assert second["metadata"]["next-row-id"] == 7
    assert [s["first-row-id"] for s in second["metadata"]["snapshots"]] == [0, 5]

    # Snapshot must have its row id range.
    response = commit_table(ns, "events", assert_main_at(200), append_updates(fake_snapshot(300, 3)), expected_code=400)
    assert_error_shape(response, "BadRequestException")
    # Row ids below `next-row-id` are taken. Client reloads and retries.
    response = commit_table(ns, "events", assert_main_at(200), append_updates(fake_v3_snapshot(300, 3, 6, 1)), expected_code=409)
    assert_error_shape(response, "CommitFailedException")
    assert load_table(ns, "events")["metadata"]["next-row-id"] == 7
    # Row id range must fit in Int64.
    response = commit_table(ns, "events", assert_main_at(200), append_updates(fake_v3_snapshot(300, 3, 2**63 - 1, 1)), expected_code=400)
    assert_error_shape(response, "BadRequestException")

    # Staged create keeps format version. Its first snapshot moves `next-row-id` too.
    staged = stage_create_table(ns, "staged", properties={"format-version": "3"}).json()["metadata"]
    assert staged["format-version"] == 3
    assert staged["next-row-id"] == 0
    committed = commit_table(
        ns, "staged", ASSERT_CREATE, create_updates_from_metadata(staged) + append_updates(fake_v3_snapshot(100, 1, 0, 4))
    ).json()
    assert committed["metadata"]["format-version"] == 3
    assert committed["metadata"]["next-row-id"] == 4


def test_format_version_3_types(started_cluster):
    ns = f"v3_types_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])

    v3_fields = [
        {"id": 1, "name": "id", "required": True, "type": "long"},
        {"id": 2, "name": "payload", "required": False, "type": "variant"},
        {"id": 3, "name": "ts", "required": False, "type": "timestamp_ns"},
        {"id": 4, "name": "nothing", "required": False, "type": "unknown"},
    ]
    v3_schema = {"type": "struct", "fields": v3_fields}
    typed = create_table(ns, "typed", schema=v3_schema, properties={"format-version": "3"}).json()["metadata"]
    assert [f["type"] for f in typed["schemas"][0]["fields"]] == ["long", "variant", "timestamp_ns", "unknown"]

    # Schema evolution accepts version 3 types too.
    new_field = {"id": 5, "name": "ts_tz", "required": False, "type": "timestamptz_ns"}
    updates = [
        {"action": "add-schema", "schema": {"type": "struct", "fields": v3_fields + [new_field]}},
        {"action": "set-current-schema", "schema-id": -1},
    ]
    evolved = commit_table(ns, "typed", [], updates).json()["metadata"]
    assert evolved["schemas"][-1]["fields"][-1]["type"] == "timestamptz_ns"

    # Type `unknown` holds only nulls, so it must be optional.
    required_unknown = {"type": "struct", "fields": [{"id": 1, "name": "x", "required": True, "type": "unknown"}]}
    response = create_table(ns, "bad", schema=required_unknown, properties={"format-version": "3"}, expected_code=400)
    assert_error_shape(response, "BadRequestException")


def test_upgrade_format_version(started_cluster):
    ns = f"upgrade_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "events")
    commit_table(ns, "events", assert_main_at(None), append_updates(fake_snapshot(100, 1)))

    def upgrade_to(format_version):
        return [{"action": "upgrade-format-version", "format-version": format_version}]

    # Row lineage starts at upgrade. Earlier snapshot has no row ids.
    upgraded = commit_table(ns, "events", [], upgrade_to(3)).json()["metadata"]
    assert upgraded["format-version"] == 3
    assert upgraded["next-row-id"] == 0
    assert "first-row-id" not in upgraded["snapshots"][0]
    appended = commit_table(ns, "events", assert_main_at(100), append_updates(fake_v3_snapshot(200, 2, 0, 3))).json()["metadata"]
    assert appended["next-row-id"] == 3

    # Repeated upgrade keeps `next-row-id`.
    repeated = commit_table(ns, "events", [], upgrade_to(3)).json()["metadata"]
    assert repeated["next-row-id"] == 3

    # Downgrade is rejected.
    response = commit_table(ns, "events", [], upgrade_to(2), expected_code=400)
    assert_error_shape(response, "BadRequestException")


def test_clickhouse_format_version_3(started_cluster):
    ns = f"chv3_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    table = f"rest_tables_db.`{ns}.events`"

    node.query(create_database_query())
    try:
        node.query(
            f"CREATE TABLE {table} (id Int64, name String) ENGINE = Iceberg SETTINGS iceberg_format_version = 3",
            settings={"allow_experimental_database_iceberg": 1},
        )
        metadata = load_table(ns, "events")["metadata"]
        assert metadata["format-version"] == 3
        assert metadata["next-row-id"] == 0

        insert = f"INSERT INTO {table} SETTINGS allow_insert_into_iceberg = 1 VALUES (1, 'a'), (2, 'b')"
        node.query(insert)
        node.query(insert)
        assert node.query(f"SELECT count() FROM {table}") == "4\n"
        assert load_table(ns, "events")["metadata"]["next-row-id"] == 4

        # Parallel inserts hit 409 on the catalog and retry.
        with ThreadPoolExecutor(max_workers=4) as executor:
            list(executor.map(lambda _: node.query(insert), range(4)))
        assert node.query(f"SELECT count() FROM {table}") == "12\n"
        metadata = load_table(ns, "events")["metadata"]
        assert metadata["next-row-id"] >= 12
        # Each snapshot starts after row ids of previous one.
        snapshots = sorted(metadata["snapshots"], key=lambda s: s["first-row-id"])
        for previous, snapshot in zip(snapshots, snapshots[1:]):
            assert previous["first-row-id"] + previous["added-rows"] <= snapshot["first-row-id"]

        # pyiceberg reads what ClickHouse wrote.
        pyiceberg_table = load_pyiceberg_catalog().load_table(f"{ns}.events")
        assert pyiceberg_table.scan().to_arrow().num_rows == 12
    finally:
        node.query("DROP DATABASE IF EXISTS rest_tables_db")


def test_secure_port(started_cluster):
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    path = "/v1/config?warehouse=my_warehouse"
    secure_url = f"https://{node.ip_address}:{CATALOG_SECURE_PORT}{path}"

    response = requests.get(secure_url, auth=DEFAULT_AUTH, verify=False)
    assert response.status_code == 200
    assert response.json() == catalog_request("GET", path).json()

    # Authentication runs on the TLS listener too.
    response = requests.get(secure_url, auth=("default", "wrong"), verify=False)
    assert response.status_code == 401
    assert_error_shape(response, "NotAuthorizedException")

    # Plain HTTP to the TLS port is refused.
    with pytest.raises(requests.exceptions.ConnectionError):
        requests.get(
            f"http://{node.ip_address}:{CATALOG_SECURE_PORT}{path}", auth=DEFAULT_AUTH
        )


def test_stage_create(started_cluster):
    ns = f"staged_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    spec = {"fields": [{"source-id": 1, "name": "id_bucket", "transform": "bucket[16]"}]}

    # Stage: the server returns the metadata.
    staged = stage_create_table(ns, "events", **{"partition-spec": spec, "properties": {"owner": "alice"}}).json()
    assert "metadata-location" not in staged
    metadata = staged["metadata"]
    table_uuid = metadata["table-uuid"]
    location = metadata["location"]
    assert location == f"{BASE_LOCATION}/{TABLES_DIRECTORY}/{table_uuid}"
    assert metadata["partition-specs"][0]["fields"][0]["field-id"] == 1000

    # Nothing is stored.
    assert not table_exists(ns, "events")
    assert list_tables(ns) == []
    assert list_metadata_files(location) == []
    assert get_keeper().get_children(f"{keeper_store_root()}/namespaces/{ns}/tables") == []

    # Commit: the updates describe the whole table and create it, with the first snapshot.
    snapshot = fake_snapshot(1001, 1)
    committed = commit_table(
        ns, "events", ASSERT_CREATE, create_updates_from_metadata(metadata) + append_updates(snapshot)
    ).json()
    assert committed["metadata-location"].startswith(f"{location}/metadata/v1-")
    assert committed["metadata-location"].endswith(".metadata.json")
    created = committed["metadata"]

    # The table is the staged one.
    for key in [
        "table-uuid", "location", "properties",
        "schemas", "current-schema-id",
        "partition-specs", "default-spec-id", "last-partition-id",
        "sort-orders", "default-sort-order-id",
    ]:
        assert created[key] == metadata[key], key

    # The snapshot is applied on top. It is the first version, so the metadata log is empty.
    assert created["current-snapshot-id"] == 1001
    assert created["refs"]["main"]["snapshot-id"] == 1001
    assert created["snapshot-log"] == [{"snapshot-id": 1001, "timestamp-ms": created["last-updated-ms"]}]
    assert created["metadata-log"] == []

    # The table now exists.
    assert table_exists(ns, "events")
    loaded = catalog_request("GET", tables_url(ns, "events")).json()
    assert loaded["metadata-location"] == committed["metadata-location"]
    assert loaded["metadata"] == created
    assert len(list_metadata_files(location)) == 1

    # Later commits continue from v1.
    second = fake_snapshot(1002, 2)
    committed = commit_table(ns, "events", assert_main_at(1001), append_updates(second)).json()
    assert f"{location}/metadata/v2-" in committed["metadata-location"]
    assert committed["metadata"]["current-snapshot-id"] == 1002
    assert len(list_metadata_files(location)) == 2


def test_stage_create_conflicts(started_cluster):
    ns = f"staged_conflicts_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "existing")
    staged = stage_create_table(ns, "t").json()["metadata"]
    create_updates = create_updates_from_metadata(staged)

    # Name conflicts.

    # Staging a name that is taken fails early.
    response = stage_create_table(ns, "existing", expected_code=409)
    assert_error_shape(response, "TableAlreadyExistsException")

    # Someone created the table between staging and the commit.
    raced = stage_create_table(ns, "raced").json()["metadata"]
    create_table(ns, "raced")
    response = commit_table(ns, "raced", ASSERT_CREATE, create_updates_from_metadata(raced), expected_code=409)
    assert_error_shape(response, "CommitFailedException")
    assert list_metadata_files(raced["location"]) == []

    # Requirements.

    # Without `assert-create` a missing table is simply missing.
    response = commit_table(ns, "t", [], create_updates, expected_code=404)
    assert_error_shape(response, "NoSuchTableException")

    # A create commit allows only `assert-create`, like the Iceberg reference catalog.
    assert_uuid = [{"type": "assert-table-uuid", "uuid": staged["table-uuid"]}]
    response = commit_table(ns, "t", ASSERT_CREATE + assert_uuid, create_updates, expected_code=400)
    assert_error_shape(response, "BadRequestException")

    # Updates.

    # Invalid updates.
    bad_updates = [
        create_updates[2:],  # no assign-uuid
        create_updates + [{"action": "set-location", "location": "s3://other-bucket/t"}],
        create_updates + [{"action": "assign-uuid", "uuid": "not-a-uuid"}],
    ]
    for updates in bad_updates:
        response = commit_table(ns, "t", ASSERT_CREATE, updates, expected_code=400)
        assert_error_shape(response, "BadRequestException")

    # Valid updates that the server does not support yet.
    unsupported_updates = [
        create_updates + [{"action": "upgrade-format-version", "format-version": 1}],
        create_updates + [{"action": "set-default-spec", "spec-id": 0}],
        create_updates + create_updates[2:3],  # a second add-schema
    ]
    for updates in unsupported_updates:
        response = commit_table(ns, "t", ASSERT_CREATE, updates, expected_code=400)
        assert_error_shape(response, "UnsupportedOperationException")

    # The partition spec and sort order updates still apply only to a create.
    response = commit_table(ns, "existing", [], create_updates[4:6], expected_code=400)
    assert_error_shape(response, "UnsupportedOperationException")

    # Access.

    # A create commit is DDL.
    response = commit_table(ns, "t", ASSERT_CREATE, create_updates, auth=("no_ddl_user", ""), expected_code=403)
    assert_error_shape(response, "ForbiddenException")

    # No failed commit created the table.
    assert not table_exists(ns, "t")
    assert list_metadata_files(staged["location"]) == []


def test_stage_create_location(started_cluster):
    ns = f"staged_location_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])

    # Stage with a client-chosen location. It is used as given, without the trailing slash.
    location = f"{BASE_LOCATION}/explicit/{ns}"
    staged = stage_create_table(ns, "events", location=location + "/").json()["metadata"]
    assert staged["location"] == location

    # The commit creates the table at that location.
    committed = commit_table(ns, "events", ASSERT_CREATE, create_updates_from_metadata(staged)).json()
    assert committed["metadata"]["location"] == location
    assert committed["metadata-location"].startswith(f"{location}/metadata/v1-")
    assert get_keeper().exists(location_node(location))

    # A stage inside the location of another table is refused.
    inner = f"{location}/data"
    response = stage_create_table(ns, "inner", location=inner, expected_code=400)
    assert_error_shape(response, "BadRequestException")
    assert f"Location {inner} overlaps location {location}" in response.json()["error"]["message"]

    # Staging stores nothing, so the commit checks the overlap again. The client sends the location in the commit.
    staged_inner = {**stage_create_table(ns, "inner").json()["metadata"], "location": inner}
    response = commit_table(ns, "inner", ASSERT_CREATE, create_updates_from_metadata(staged_inner), expected_code=400)
    assert_error_shape(response, "BadRequestException")
    assert f"Location {inner} overlaps location {location}" in response.json()["error"]["message"]
    assert not table_exists(ns, "inner")
    assert list_metadata_files(inner) == []

    # A commit cannot move a table into a catalog directory of another uuid.
    staged = stage_create_table(ns, "moved").json()["metadata"]
    foreign = f"{BASE_LOCATION}/{TABLES_DIRECTORY}/{uuid.uuid4()}"
    for bad_location in [foreign, f"{foreign}/{TABLES_DIRECTORY}/{staged['table-uuid']}"]:
        updates = create_updates_from_metadata({**staged, "location": bad_location})
        response = commit_table(ns, "moved", ASSERT_CREATE, updates, expected_code=400)
        assert_error_shape(response, "BadRequestException")
        assert "reserved path component" in response.json()["error"]["message"]
    assert not table_exists(ns, "moved")


def test_pyiceberg_create_table_transaction(started_cluster):
    ns = f"pyiceberg_ctas_{uuid.uuid4().hex[:8]}"
    catalog = load_pyiceberg_catalog()
    catalog.create_namespace(ns)
    schema = Schema(
        NestedField(field_id=1, name="id", field_type=LongType(), required=True),
        NestedField(field_id=2, name="name", field_type=StringType(), required=False),
    )
    rows = pa.Table.from_pylist(
        [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}],
        schema=pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("name", pa.string())]),
    )

    # CTAS: the table appears together with its first data.
    transaction = catalog.create_table_transaction(f"{ns}.events", schema=schema)
    transaction.append(rows)
    assert not table_exists(ns, "events")
    transaction.commit_transaction()

    # pyiceberg reads it back.
    table = catalog.load_table(f"{ns}.events")
    assert len(table.metadata.snapshots) == 1
    assert table.scan().to_arrow().num_rows == 2

    # ClickHouse reads it too.
    node.query(create_database_query())
    try:
        assert node.query(f"SELECT id, name FROM rest_tables_db.`{ns}.events` ORDER BY id") == "1\ta\n2\tb\n"
    finally:
        node.query("DROP DATABASE IF EXISTS rest_tables_db")


VENDING_HEADERS = {"X-Iceberg-Access-Delegation": "vended-credentials"}


REFRESH_ENDPOINT_PROPERTY = "client.refresh-credentials-endpoint"


def assert_vended_keys(config):
    # The mock STS hands out the keys of `minio_user`.
    assert config["s3.access-key-id"] == sts_access_key
    assert config["s3.secret-access-key"] == sts_secret_key
    current_time_ms = time.time() * 1000
    assert int(config["s3.session-token-expires-at-ms"]) > current_time_ms


# Iceberg Java and Trino accept only one S3 credential.
def single_storage_credential(result):
    storage_credentials = result["storage-credentials"]
    assert len(storage_credentials) == 1
    return storage_credentials[0]


# A staged table has no `refresh_endpoint`, because the catalog has no record of it.
def assert_vended_credentials(result, refresh_endpoint=None):
    assert_vended_keys(result["config"])
    assert result["config"].get(REFRESH_ENDPOINT_PROPERTY) == refresh_endpoint

    credential = single_storage_credential(result)
    # The credentials are for the table location.
    assert credential["prefix"] == result["metadata"]["location"]
    assert_vended_keys(credential["config"])


def credentials_endpoint(ns, table):
    return f"v1/my_warehouse/namespaces/{ns}/tables/{table}/credentials"


def load_credentials(endpoint, **kwargs):
    return catalog_request("GET", f"/{endpoint}", **kwargs)


def assert_no_credentials(result):
    assert "config" not in result
    assert "storage-credentials" not in result


# The mock STS ignores the session policy, so this test does not check the table scope.
def test_vended_credentials(started_cluster):
    ns = f"vended_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])

    # Create, stage-create and load give credentials.
    events_endpoint = credentials_endpoint(ns, "events")
    assert_vended_credentials(create_table(ns, "events", headers=VENDING_HEADERS).json(), events_endpoint)
    assert_vended_credentials(stage_create_table(ns, "staged", headers=VENDING_HEADERS).json())
    assert_vended_credentials(load_table(ns, "events", headers=VENDING_HEADERS), events_endpoint)

    # A staged table at a location picked by the client gets credentials too.
    custom = f"{BASE_LOCATION}/custom/{ns}"
    assert_vended_credentials(stage_create_table(ns, "staged", headers=VENDING_HEADERS, location=custom).json())

    # A stage at the location of another table is refused, so no credentials cover that table.
    outer = f"{BASE_LOCATION}/outer/{ns}"
    create_table(ns, "outer", location=outer)
    response = stage_create_table(ns, "inner", headers=VENDING_HEADERS, location=f"{outer}/data", expected_code=400)
    assert_error_shape(response, "BadRequestException")
    assert f"overlaps location {outer}" in response.json()["error"]["message"]

    # The header can list several mechanisms.
    headers = {"X-Iceberg-Access-Delegation": "remote-signing, vended-credentials"}
    assert_vended_credentials(load_table(ns, "events", headers=headers), events_endpoint)

    # A commit response has no credentials.
    assert_no_credentials(commit_table(ns, "events", [], [], headers=VENDING_HEADERS).json())

    # Register gives credentials, because clients use its response as a loaded table.
    metadata_location = unregister_table(ns, "events").json()["metadata-location"]
    registered = register_table(ns, "registered", metadata_location, headers=VENDING_HEADERS).json()
    assert_vended_credentials(registered, credentials_endpoint(ns, "registered"))


def test_load_credentials(started_cluster):
    parent = f"vended_{uuid.uuid4().hex[:8]}"
    create_namespace([parent])
    create_namespace([parent, "a b"])
    table = create_table(f"{parent}\x1fa b", "my events", headers=VENDING_HEADERS).json()

    # Names in the endpoint path are percent-encoded.
    endpoint = table["config"][REFRESH_ENDPOINT_PROPERTY]
    assert endpoint == f"v1/my_warehouse/namespaces/{parent}%1Fa%20b/tables/my%20events/credentials"

    # The endpoint needs no `X-Iceberg-Access-Delegation` header.
    result = load_credentials(endpoint).json()
    assert list(result) == ["storage-credentials"]
    credential = single_storage_credential(result)
    assert credential["prefix"] == table["metadata"]["location"]
    assert_vended_keys(credential["config"])

    # A user who cannot write gets credentials too.
    load_credentials(endpoint, auth=("readonly_user", ""))

    response = load_credentials(credentials_endpoint(parent, "missing"), expected_code=404)
    assert_error_shape(response, "NoSuchTableException")
    response = load_credentials(credentials_endpoint("missing", "events"), expected_code=404)
    assert_error_shape(response, "NoSuchNamespaceException")


def test_vended_credentials_need_header(started_cluster):
    ns = f"vended_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])

    assert_no_credentials(create_table(ns, "events").json())
    assert_no_credentials(stage_create_table(ns, "staged").json())
    assert_no_credentials(load_table(ns, "events"))


def set_sts_failure(enabled):
    response = requests.post(f"http://{sts.ip_address}/fail", params={"enabled": int(enabled)})
    assert response.status_code == 200, response.text


def assert_vending_failed(response):
    assert_error_shape(response, "ServiceFailureException")
    # The STS message can name the identity of the server, so the client does not get it.
    assert response.json()["error"]["message"] == "Storage request failed"
    assert_no_credentials(response.json())


def test_vended_credentials_sts_failure(started_cluster):
    ns = f"vended_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "events")

    set_sts_failure(True)
    try:
        response = catalog_request("GET", tables_url(ns, "events"), headers=VENDING_HEADERS, expected_code=500)
        assert_vending_failed(response)

        # A failed create leaves no table behind.
        assert_vending_failed(create_table(ns, "failed", headers=VENDING_HEADERS, expected_code=500))
        assert not table_exists(ns, "failed")
    finally:
        set_sts_failure(False)


def overwrite_metadata_file(metadata_location, metadata):
    data = json.dumps(metadata).encode()
    cluster.minio_client.put_object(BUCKET, metadata_key(metadata_location), io.BytesIO(data), len(data))


def vended_prefix(ns, table):
    return single_storage_credential(load_table(ns, table, headers=VENDING_HEADERS))["prefix"]


# A client with write credentials can overwrite `location` in the metadata file.
# Credentials must stay scoped to the table root that the catalog assigned.
def test_vended_credentials_ignore_location_in_metadata_file(started_cluster):
    ns = f"vended_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    table = create_table(ns, "events").json()
    table_root = table["metadata"]["location"]
    bucket_root = f"s3://{BUCKET}"

    # Client points `location` at the whole bucket.
    overwrite_metadata_file(table["metadata-location"], {**table["metadata"], "location": bucket_root})
    assert load_table(ns, "events")["metadata"]["location"] == bucket_root

    # Load still vends for the table root.
    assert vended_prefix(ns, "events") == table_root

    # A commit writes the next metadata file under the table root.
    committed = commit_table(ns, "events", [], append_updates(fake_snapshot(1, 1))).json()
    assert committed["metadata-location"].startswith(f"{table_root}/metadata/v2-")
    assert vended_prefix(ns, "events") == table_root


def test_vended_credentials_readonly_user(started_cluster):
    ns = f"vended_{uuid.uuid4().hex[:8]}"
    create_namespace([ns])
    create_table(ns, "events")
    readonly_auth = ("readonly_user", "")

    # A user who cannot write gets credentials on load.
    assert_vended_credentials(
        load_table(ns, "events", auth=readonly_auth, headers=VENDING_HEADERS), credentials_endpoint(ns, "events")
    )

    response = create_table(ns, "forbidden", auth=readonly_auth, headers=VENDING_HEADERS, expected_code=403)
    assert_error_shape(response, "ForbiddenException")


SERVER_CREDENTIAL = {"type": "server"}
# The only location where the server config allows a `server` warehouse.
SERVER_ALLOWED_LOCATION = f"s3://{BUCKET}/server_wh"


def create_server_warehouse(name, base_location=None, expected_code=200):
    body = {"name": name, "base_location": base_location or f"{SERVER_ALLOWED_LOCATION}/{name}", "credential": SERVER_CREDENTIAL}
    return catalog_request("POST", WAREHOUSES_URL, json=body, expected_code=expected_code)


def server_tables_url(warehouse, table=None):
    url = f"/v1/{warehouse}/namespaces/ns/tables"
    return url if table is None else f"{url}/{table}"


# Create and load ask for vended credentials.
def create_server_table(warehouse, name):
    body = {"name": name, "schema": DEFAULT_SCHEMA}
    return catalog_request("POST", server_tables_url(warehouse), json=body, headers=VENDING_HEADERS).json()


def load_server_table(warehouse, name, auth=None, expected_code=200):
    return catalog_request(
        "GET", server_tables_url(warehouse, name), headers=VENDING_HEADERS, auth=auth, expected_code=expected_code
    )


# A `server` warehouse with one namespace, `ns`.
@pytest.fixture
def server_warehouse(started_cluster):
    name = f"server_{uuid.uuid4().hex[:8]}"
    # The credential has no secrets to hide.
    assert create_server_warehouse(name).json()["credential"] == SERVER_CREDENTIAL
    catalog_request("POST", f"/v1/{name}/namespaces", json={"namespace": ["ns"]})
    yield name
    for table in catalog_request("GET", server_tables_url(name)).json()["identifiers"]:
        catalog_request("DELETE", server_tables_url(name, table["name"]), expected_code=204)
    catalog_request("DELETE", f"/v1/{name}/namespaces/ns", expected_code=204)
    delete_warehouse(name)


# An S3 client that has only the credentials from the catalog.
def vended_s3_client(config):
    return Minio(
        f"{cluster.minio_ip}:{cluster.minio_port}",
        access_key=config["s3.access-key-id"],
        secret_key=config["s3.secret-access-key"],
        session_token=config["s3.session-token"],
        secure=False,
        region="us-east-1",
    )


def put_file(s3, key):
    s3.put_object(BUCKET, key, io.BytesIO(b"data"), 4)


def assert_access_denied(action):
    with pytest.raises(S3Error) as error:
        action()
    assert error.value.code == "AccessDenied", error.value


def assert_location_not_allowed(response):
    assert_error_shape(response, "BadRequestException")
    assert "server_credentials_allowed_locations" in response.json()["error"]["message"]


def test_server_warehouse_outside_allowed_location(started_cluster):
    name = f"server_{uuid.uuid4().hex[:8]}"
    base_location = f"s3://{BUCKET}/{name}"
    assert_location_not_allowed(create_server_warehouse(name, base_location=base_location, expected_code=400))

    # An existing warehouse cannot change its credential to `server` either.
    create_warehouse(name, base_location)
    stored = stored_warehouse_definition(name)
    credential_url = f"{WAREHOUSES_URL}/{name}/credential"
    assert_location_not_allowed(
        catalog_request("PUT", credential_url, json={"credential": SERVER_CREDENTIAL}, expected_code=400)
    )
    assert stored_warehouse_definition(name) == stored
    delete_warehouse(name)


# The server keeps a loaded warehouse in memory. A config reload restarts the catalog, so the warehouse is checked again.
def test_server_warehouse_location_removed_from_config(server_warehouse):
    create_server_table(server_warehouse, "events")

    def rename_allowed_location(old, new):
        node.replace_in_config("/etc/clickhouse-server/config.d/iceberg_rest_catalog.xml", old, new)
        node.query("SYSTEM RELOAD CONFIG")
        wait_catalog_ready()

    rename_allowed_location("server_wh", "removed_wh")
    try:
        assert_location_not_allowed(load_server_table(server_warehouse, "events", expected_code=400))
    finally:
        rename_allowed_location("removed_wh", "server_wh")

    assert "config" in load_server_table(server_warehouse, "events").json()


# Uses the vended credentials against MinIO directly. MinIO enforces their session policy.
# `warehouse_access_key` is the key that the server uses to get them.
def check_vended_credentials_scope(warehouse, warehouse_access_key):
    events = create_server_table(warehouse, "events")
    other = create_server_table(warehouse, "other")
    events_dir = metadata_key(events["metadata"]["location"])
    events_metadata_file = metadata_key(events["metadata-location"])
    events_data_file = f"{events_dir}/data/file.parquet"
    other_dir = metadata_key(other["metadata"]["location"])
    other_metadata_file = metadata_key(other["metadata-location"])

    # The credentials are temporary. They are not the keys of the warehouse.
    config = events["config"]
    assert config["s3.access-key-id"] != warehouse_access_key
    assert config["s3.session-token"]

    # They read, write, list and delete inside the table.
    s3 = vended_s3_client(config)
    s3.get_object(BUCKET, events_metadata_file).read()
    put_file(s3, events_data_file)
    assert [obj.object_name for obj in s3.list_objects(BUCKET, f"{events_dir}/data/")] == [events_data_file]
    s3.remove_object(BUCKET, events_data_file)

    # They do not work for another table.
    assert_access_denied(lambda: s3.get_object(BUCKET, other_metadata_file))
    assert_access_denied(lambda: put_file(s3, f"{other_dir}/data/file.parquet"))
    assert_access_denied(lambda: list(s3.list_objects(BUCKET, f"{other_dir}/")))

    # A user who cannot write gets credentials that cannot write.
    readonly = load_server_table(warehouse, "events", auth=("readonly_user", "")).json()
    readonly_s3 = vended_s3_client(readonly["config"])
    readonly_s3.get_object(BUCKET, events_metadata_file).read()
    assert_access_denied(lambda: put_file(readonly_s3, events_data_file))


def test_server_vended_credentials(server_warehouse):
    check_vended_credentials_scope(server_warehouse, MINIO_USER)


# Kubernetes rotates the token, so the vendor reads the token file for each request.
def test_server_vended_credentials_wrong_token(server_warehouse):
    create_server_table(server_warehouse, "events")

    node.exec_in_container(["bash", "-c", f"echo wrong-token > {WEB_IDENTITY_TOKEN_FILE}"])
    try:
        response = load_server_table(server_warehouse, "events", expected_code=500)
        assert_error_shape(response, "ServiceFailureException")
    finally:
        node.exec_in_container(["bash", "-c", f"echo {WEB_IDENTITY_TOKEN} > {WEB_IDENTITY_TOKEN_FILE}"])

    assert "config" in load_server_table(server_warehouse, "events").json()


def static_key_credential():
    return {"type": "static_key", "access_key_id": sts_access_key, "secret_access_key": sts_secret_key}


HIDDEN_STATIC_KEY_CREDENTIAL = {"type": "static_key", "access_key_id": "[HIDDEN]", "secret_access_key": "[HIDDEN]"}


def create_static_key_warehouse(name, base_location=None, credential=None, expected_code=200):
    body = {
        "name": name,
        "base_location": base_location or f"s3://{BUCKET}/{name}",
        "credential": credential or static_key_credential(),
    }
    return catalog_request("POST", WAREHOUSES_URL, json=body, expected_code=expected_code)


# STS refuses every `AssumeRole` request inside this block.
@contextmanager
def sts_unavailable():
    set_sts_failure(True)
    try:
        yield
    finally:
        set_sts_failure(False)


# A `static_key` warehouse with one namespace, `ns`.
@pytest.fixture
def static_key_warehouse(started_cluster):
    name = f"static_key_{uuid.uuid4().hex[:8]}"
    create_static_key_warehouse(name)
    catalog_request("POST", f"/v1/{name}/namespaces", json={"namespace": ["ns"]})
    yield name
    for table in catalog_request("GET", server_tables_url(name)).json()["identifiers"]:
        catalog_request("DELETE", server_tables_url(name, table["name"]), expected_code=204)
    catalog_request("DELETE", f"/v1/{name}/namespaces/ns", expected_code=204)
    delete_warehouse(name)


def test_static_key_warehouse_needs_no_sts(started_cluster):
    name = f"static_key_{uuid.uuid4().hex[:8]}"
    expected = {"name": name, "base_location": f"s3://{BUCKET}/{name}", "credential": HIDDEN_STATIC_KEY_CREDENTIAL}

    with sts_unavailable():
        assert create_static_key_warehouse(name).json() == expected
        assert catalog_request("GET", f"{WAREHOUSES_URL}/{name}").json() == expected

        # The server writes the metadata file of a new table with the key of the warehouse.
        catalog_request("POST", f"/v1/{name}/namespaces", json={"namespace": ["ns"]})
        catalog_request("POST", server_tables_url(name), json={"name": "events", "schema": DEFAULT_SCHEMA})
        assert catalog_request("GET", server_tables_url(name, "events")).json()["metadata"]["location"]

    # Keeper holds the real key, so the catalog can use it after a restart.
    assert stored_warehouse_definition(name)["credential"] == static_key_credential()

    catalog_request("DELETE", server_tables_url(name, "events"), expected_code=204)
    catalog_request("DELETE", f"/v1/{name}/namespaces/ns", expected_code=204)
    delete_warehouse(name)


def test_static_key_warehouse_validation(started_cluster):
    name = f"static_key_{uuid.uuid4().hex[:8]}"
    valid = static_key_credential()

    def bad_request(credential):
        response = create_static_key_warehouse(name, credential=credential, expected_code=400)
        assert_error_shape(response, "BadRequestException")
        message = response.json()["error"]["message"]
        assert sts_secret_key not in message
        return message

    for field in ["access_key_id", "secret_access_key"]:
        assert field in bad_request({key: value for key, value in valid.items() if key != field})
        assert field in bad_request({**valid, field: ""})
    # Without `role_arn`, these fields would be silently unused.
    for field in ["external_id", "role_session_name"]:
        assert "role_arn" in bad_request({**valid, field: "value"})
    assert "unknown_field" in bad_request({**valid, "unknown_field": "value"})
    # The server checks the key against the location before it stores anything.
    assert "SignatureDoesNotMatch" in bad_request({**valid, "secret_access_key": "wrong"})

    assert not get_keeper().exists(f"{KEEPER_PARENT}/{name}")


def test_static_key_warehouse_rotation(static_key_warehouse):
    credential_url = f"{WAREHOUSES_URL}/{static_key_warehouse}/credential"

    def create_table_in_warehouse(name):
        catalog_request("POST", server_tables_url(static_key_warehouse), json={"name": name, "schema": DEFAULT_SCHEMA})

    stored = stored_warehouse_definition(static_key_warehouse)
    wrong = {**static_key_credential(), "secret_access_key": "wrong"}
    catalog_request("PUT", credential_url, json={"credential": wrong}, expected_code=400)
    assert stored_warehouse_definition(static_key_warehouse) == stored
    create_table_in_warehouse("after_wrong_key")

    # Temporary keys have a session token. MinIO refuses these keys without it.
    client = boto3.client(
        "sts",
        endpoint_url=f"http://{cluster.minio_ip}:{cluster.minio_port}",
        aws_access_key_id=sts_access_key,
        aws_secret_access_key=sts_secret_key,
        region_name="us-east-1",
    )
    keys = client.assume_role(RoleArn=CREDENTIAL["role_arn"], RoleSessionName="test")["Credentials"]
    temporary = {"type": "static_key", "access_key_id": keys["AccessKeyId"], "secret_access_key": keys["SecretAccessKey"]}
    catalog_request("PUT", credential_url, json={"credential": temporary}, expected_code=400)
    temporary["session_token"] = keys["SessionToken"]
    catalog_request("PUT", credential_url, json={"credential": temporary}, expected_code=204)
    shown = catalog_request("GET", f"{WAREHOUSES_URL}/{static_key_warehouse}").json()["credential"]
    assert shown == {**HIDDEN_STATIC_KEY_CREDENTIAL, "session_token": "[HIDDEN]"}
    create_table_in_warehouse("with_session_token")

    # The type can change in both directions. No field of the old type stays.
    for credential in [CREDENTIAL, static_key_credential()]:
        catalog_request("PUT", credential_url, json={"credential": credential}, expected_code=204)
        assert stored_warehouse_definition(static_key_warehouse) == {**stored, "credential": credential}
        create_table_in_warehouse(f"with_{credential['type']}")


# `configs/s3.xml` sets another way to authenticate for each of these locations. The key of the warehouse wins.
@pytest.mark.parametrize("server_setting", ["role_arn", "no_sign_request", "session_token"])
def test_static_key_warehouse_ignores_server_s3_auth(started_cluster, server_setting):
    name = f"static_key_{uuid.uuid4().hex[:8]}"
    with sts_unavailable():
        create_static_key_warehouse(name, base_location=f"s3://{BUCKET}/static_key_{server_setting}/{name}")
    delete_warehouse(name)


# The key of the warehouse gives access to every table and has no expiration time, so the catalog does not hand it out.
def test_static_key_warehouse_vends_no_credentials(static_key_warehouse):
    body = {"name": "events", "schema": DEFAULT_SCHEMA}
    url = server_tables_url(static_key_warehouse)

    # PyIceberg sends the header by default. A client with its own keys must be able to use the table.
    created = catalog_request("POST", url, json=body, headers=VENDING_HEADERS)
    loaded = catalog_request("GET", f"{url}/events", headers=VENDING_HEADERS)
    for response in [created, loaded]:
        assert_no_credentials(response.json())
        assert sts_access_key not in response.text
        assert sts_secret_key not in response.text

    # This request asks for nothing but credentials.
    response = catalog_request("GET", f"{url}/events/credentials", expected_code=400)
    assert_error_shape(response, "BadRequestException")
    assert "static_key" in response.json()["error"]["message"]
    assert sts_secret_key not in response.text


# With `role_arn`, the server signs `AssumeRole` with the key of the warehouse. Here the STS is MinIO, which checks the signature.
@pytest.fixture
def static_key_role_warehouse(static_key_warehouse):
    credential = {
        **static_key_credential(),
        "role_arn": CREDENTIAL["role_arn"],
        "external_id": EXTERNAL_ID,
        "role_session_name": ROLE_SESSION_NAME,
    }
    credential_url = f"{WAREHOUSES_URL}/{static_key_warehouse}/credential"
    catalog_request("PUT", credential_url, json={"credential": credential}, expected_code=204)
    assert stored_warehouse_definition(static_key_warehouse)["credential"] == credential
    shown = catalog_request("GET", f"{WAREHOUSES_URL}/{static_key_warehouse}").json()["credential"]
    assert shown == {
        **HIDDEN_STATIC_KEY_CREDENTIAL,
        "role_arn": CREDENTIAL["role_arn"],
        "external_id": "[HIDDEN]",
        "role_session_name": "[HIDDEN]",
    }
    return static_key_warehouse


def test_static_key_vended_credentials(static_key_role_warehouse):
    check_vended_credentials_scope(static_key_role_warehouse, sts_access_key)


def test_static_key_vended_credentials_refresh(static_key_role_warehouse):
    table = create_server_table(static_key_role_warehouse, "events")
    result = load_credentials(table["config"][REFRESH_ENDPOINT_PROPERTY]).json()
    config = single_storage_credential(result)["config"]
    vended_s3_client(config).get_object(BUCKET, metadata_key(table["metadata-location"])).read()


# The database takes its storage keys from the catalog, because `vended_credentials` is on by default.
def test_static_key_vended_credentials_clickhouse_client(static_key_role_warehouse):
    create_server_table(static_key_role_warehouse, "events")
    db = "ch_static_key_vended_db"
    table = f"{db}.`ns.events`"
    node.query(clickhouse_catalog_database_query(db, warehouse=static_key_role_warehouse))
    try:
        node.query(f"INSERT INTO {table} SETTINGS allow_insert_into_iceberg = 1 VALUES (1, 'a'), (2, 'b')")
        assert node.query(f"SELECT id, name FROM {table} ORDER BY id") == "1\ta\n2\tb\n"
    finally:
        node.query(f"DROP DATABASE IF EXISTS {db}")


def test_static_key_warehouse_clickhouse_insert(static_key_warehouse):
    catalog_request("POST", server_tables_url(static_key_warehouse), json={"name": "events", "schema": DEFAULT_SCHEMA})
    db = "ch_static_key_warehouse_db"
    table = f"{db}.`ns.events`"
    client_keys = f"""
        , vended_credentials = 0,
        aws_access_key_id = '{minio_access_key}',
        aws_secret_access_key = '{minio_secret_key}'
    """

    node.query(clickhouse_catalog_database_query(db, client_keys, warehouse=static_key_warehouse))
    try:
        # The catalog writes the metadata file of the commit with the key of the warehouse.
        with sts_unavailable():
            node.query(f"INSERT INTO {table} SETTINGS allow_insert_into_iceberg = 1 VALUES (1, 'a'), (2, 'b')")
            assert node.query(f"SELECT id, name FROM {table} ORDER BY id") == "1\ta\n2\tb\n"
    finally:
        node.query(f"DROP DATABASE IF EXISTS {db}")
