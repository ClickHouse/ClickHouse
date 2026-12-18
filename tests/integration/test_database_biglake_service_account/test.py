import base64
import json
import os
import time

import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from helpers.cluster import ClickHouseCluster
from helpers.mock_servers import start_mock_servers

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node")
# Allows the default metadata service host; `remote_url_allow_hosts` stops the token request before it is sent.
default_metadata_node = cluster.add_instance(
    "default_metadata_node",
    main_configs=[
        "configs/remote_url_allow_hosts.xml",
        "configs/default_metadata_service_host.xml",
    ],
)
# Only `node` (where the mock runs) is allowed, so a token endpoint on any other host must be rejected.
restricted_node = cluster.add_instance(
    "restricted_node", main_configs=["configs/remote_url_allow_hosts.xml"]
)
# Gets a service account key in its server `<s3>` endpoint config at test time.
server_key_node = cluster.add_instance("server_key_node")
# The only instance that may ask a Google metadata service for a token: the one that the mock imitates on `node`.
metadata_node = cluster.add_instance(
    "metadata_node", main_configs=["configs/biglake_metadata_service_hosts.xml"]
)

MOCK_PORT = 8939
# The port of the Google metadata service is not configurable.
METADATA_PORT = 80
SA_CLIENT_EMAIL = "tester@example-project.iam.gserviceaccount.com"
SA_TOKEN = "test-sa-token"
METADATA_TOKEN = "test-metadata-token"
PROJECT = "test-project"
CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform"

# A throwaway key generated per run, used only for signing JWTs to the mock server.
PRIVATE_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
PRIVATE_KEY_PEM = PRIVATE_KEY.private_bytes(
    serialization.Encoding.PEM,
    serialization.PrivateFormat.PKCS8,
    serialization.NoEncryption(),
).decode()


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        start_mock_servers(
            cluster,
            os.path.dirname(__file__),
            [("biglake_mock_server.py", "node", MOCK_PORT, [str(METADATA_PORT)])],
        )
        yield cluster
    finally:
        cluster.shutdown()


def mock_ctl(path):
    return cluster.exec_in_container(
        cluster.get_container_id("node"),
        ["curl", "-s", f"http://localhost:{MOCK_PORT}{path}"],
    )


def b64url_decode(data):
    return base64.urlsafe_b64decode(data + "=" * (-len(data) % 4))


def sql_str(value):
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def service_account_key(client_email=SA_CLIENT_EMAIL, token_host="localhost"):
    return json.dumps(
        {
            "type": "service_account",
            "project_id": PROJECT,
            "client_email": client_email,
            "private_key": PRIVATE_KEY_PEM,
            "token_uri": f"http://{token_host}:{MOCK_PORT}/token",
        }
    )


def create_database(instance, name, key, catalog_host="localhost", extra_settings=""):
    return instance.query_and_get_answer_with_error(
        f"""
        CREATE DATABASE {name}
        ENGINE = DataLakeCatalog('http://{catalog_host}:{MOCK_PORT}/iceberg')
        SETTINGS catalog_type = 'biglake', warehouse = 'gs://bucket', google_project_id = '{PROJECT}',
            google_service_account_key = {sql_str(key)} {extra_settings}
        """,
        settings={"allow_database_iceberg": 1},
    )


def issuers_of_new_assertions(instance, query, allow_server_credentials):
    """Run the query and return the `iss` claims of the assertions the mock received during it, and the query error."""
    mock_ctl("/__reset__")
    _, error = instance.query_and_get_answer_with_error(
        query,
        settings={
            "s3_allow_server_credentials_in_user_queries": allow_server_credentials
        },
    )
    assertions = json.loads(mock_ctl("/__stats__"))["assertions"]
    return [
        json.loads(b64url_decode(a.split(".")[1]))["iss"] for a in assertions
    ], error


def test_service_account_key_auth():
    mock_ctl("/__reset__")
    node.query("DROP DATABASE IF EXISTS biglake_sa")

    _, error = create_database(node, "biglake_sa", service_account_key())
    assert error == ""
    assert node.query("SHOW TABLES FROM biglake_sa") == ""

    stats = json.loads(mock_ctl("/__stats__"))

    # The token was minted once, from a JWT signed with the service account key.
    assert len(stats["assertions"]) == 1
    header_b64, claims_b64, signature_b64 = stats["assertions"][0].split(".")
    header = json.loads(b64url_decode(header_b64))
    claims = json.loads(b64url_decode(claims_b64))
    assert header == {"alg": "RS256", "typ": "JWT"}
    assert claims["iss"] == SA_CLIENT_EMAIL
    assert claims["scope"] == CLOUD_PLATFORM_SCOPE
    assert claims["aud"] == f"http://localhost:{MOCK_PORT}/token"
    assert claims["iat"] < claims["exp"] <= claims["iat"] + 3600
    # Raises InvalidSignature if the assertion was not signed with the key.
    PRIVATE_KEY.public_key().verify(
        b64url_decode(signature_b64),
        f"{header_b64}.{claims_b64}".encode(),
        padding.PKCS1v15(),
        hashes.SHA256(),
    )

    # Every catalog request carried the minted token and the project.
    requests = stats["catalog_requests"]
    assert {r["path"] for r in requests} >= {
        "/iceberg/v1/config",
        "/iceberg/v1/namespaces",
    }
    for request in requests:
        assert request["authorization"] == f"Bearer {SA_TOKEN}"
        assert request["user_project"] == PROJECT

    # The key is a secret.
    create_query = node.query("SHOW CREATE DATABASE biglake_sa")
    assert "google_service_account_key = \\'[HIDDEN]\\'" in create_query
    assert "PRIVATE KEY" not in create_query
    assert SA_CLIENT_EMAIL not in create_query

    node.query("DROP DATABASE biglake_sa")


def test_service_account_token_renewal():
    """An expired token is renewed with a new assertion signed by the key, and catalog requests keep working."""
    mock_ctl("/__reset__")
    # ClickHouse renews a token after 9/10 of its lifetime, i.e. after one second here.
    mock_ctl("/__set_expires_in__?seconds=2")
    node.query("DROP DATABASE IF EXISTS biglake_sa_renewal")
    _, error = create_database(node, "biglake_sa_renewal", service_account_key())
    assert error == ""

    deadline = time.monotonic() + 60
    while len(json.loads(mock_ctl("/__stats__"))["assertions"]) < 2:
        assert time.monotonic() < deadline, "the token was not renewed"
        assert node.query("SHOW TABLES FROM biglake_sa_renewal") == ""
        time.sleep(0.2)

    stats = json.loads(mock_ctl("/__stats__"))
    for assertion in stats["assertions"]:
        claims = json.loads(b64url_decode(assertion.split(".")[1]))
        assert claims["iss"] == SA_CLIENT_EMAIL
    for request in stats["catalog_requests"]:
        assert request["authorization"] == f"Bearer {SA_TOKEN}"

    node.query("DROP DATABASE biglake_sa_renewal")
    mock_ctl("/__reset__")


def test_metadata_service_auth():
    """Without a key and without an ADC triple, the token comes from the Google metadata service, that is, the
    identity of the server: the creator of the database opts in, and the server config allows the host."""
    mock_ctl("/__reset__")
    metadata_node.query("DROP DATABASE IF EXISTS biglake_metadata")
    metadata_node.query(
        f"""
        CREATE DATABASE biglake_metadata
        ENGINE = DataLakeCatalog('http://node:{MOCK_PORT}/iceberg')
        SETTINGS catalog_type = 'biglake', warehouse = 'gs://bucket', google_project_id = '{PROJECT}',
            google_metadata_service = 'node', google_service_account = 'default'
        """,
        settings={
            "allow_database_iceberg": 1,
            "s3_allow_server_credentials_in_user_queries": 1,
        },
    )
    assert metadata_node.query("SHOW TABLES FROM biglake_metadata") == ""

    stats = json.loads(mock_ctl("/__stats__"))

    # The metadata service got requests only for the token of the service account, with the header that it requires.
    assert stats["metadata_requests"]
    for request in stats["metadata_requests"]:
        assert request == {
            "path": "/computeMetadata/v1/instance/service-accounts/default/token",
            "flavor": "Google",
        }
    # No token came from the OAuth 2.0 token endpoint.
    assert stats["assertions"] == []

    # Every catalog request carried the token of the metadata service and the project.
    requests = stats["catalog_requests"]
    assert {r["path"] for r in requests} >= {
        "/iceberg/v1/config",
        "/iceberg/v1/namespaces",
    }
    for request in requests:
        assert request["authorization"] == f"Bearer {METADATA_TOKEN}"
        assert request["user_project"] == PROJECT

    metadata_node.query("DROP DATABASE biglake_metadata")
    mock_ctl("/__reset__")


def test_token_endpoint_rejects_assertion():
    node.query("DROP DATABASE IF EXISTS biglake_sa_unknown")
    _, error = create_database(
        node,
        "biglake_sa_unknown",
        service_account_key(client_email="intruder@example.com"),
    )
    assert "AUTHENTICATION_FAILED" in error
    assert "Failed to obtain GCP access token" in error
    # The reason given by the token endpoint is part of the error.
    assert "unknown service account" in error


def test_metadata_service_defaults():
    """Without a key and without an ADC triple, the token is requested from `metadata.google.internal` for the
    `default` service account, unless the settings name another host or account."""

    def request_token(name, extra_settings=""):
        default_metadata_node.query(f"DROP DATABASE IF EXISTS {name}")
        _, error = default_metadata_node.query_and_get_answer_with_error(
            f"""
            CREATE DATABASE {name}
            ENGINE = DataLakeCatalog('http://node:{MOCK_PORT}/iceberg')
            SETTINGS catalog_type = 'biglake', warehouse = 'gs://bucket', google_project_id = '{PROJECT}' {extra_settings}
            """,
            settings={
                "allow_database_iceberg": 1,
                "s3_allow_server_credentials_in_user_queries": 1,
            },
        )
        return error

    error = request_token("biglake_metadata_default")
    assert "UNACCEPTABLE_URL" in error
    assert "metadata.google.internal:80" in error
    assert default_metadata_node.contains_in_log(
        "Requesting Google Cloud access token from metadata service: "
        "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token"
    )

    error = request_token(
        "biglake_metadata_explicit",
        ", google_metadata_service = 'metadata.google.internal', google_service_account = 'explicit-account'",
    )
    assert "UNACCEPTABLE_URL" in error
    assert default_metadata_node.contains_in_log(
        "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/explicit-account/token"
    )

    error = request_token(
        "biglake_metadata_other_host", ", google_metadata_service = '169.254.169.254'"
    )
    assert "BAD_ARGUMENTS" in error
    assert (
        "google_metadata_service host `169.254.169.254` is not in the server-side allow-list"
        in error
    )


def test_token_endpoint_must_be_allowed():
    restricted_node.query("DROP DATABASE IF EXISTS biglake_sa_forbidden")
    _, error = create_database(
        restricted_node,
        "biglake_sa_forbidden",
        service_account_key(token_host="forbidden.example.com"),
        catalog_host="node",
    )
    assert "UNACCEPTABLE_URL" in error
    assert "forbidden.example.com" in error


def test_server_key_not_used_by_restricted_session():
    """A service account key of the server `<s3>` config stays the server's after an opt-in session creates a table:
    it follows a rotation of the server config, and a restricted session never mints a token with it.
    """
    data_url = f"http://node:{MOCK_PORT}/data"
    rotated_email = "rotated@example-project.iam.gserviceaccount.com"
    user_email = "user@example-project.iam.gserviceaccount.com"
    user_key = service_account_key(client_email=user_email, token_host="node")

    def set_server_key(server_key):
        server_key_node.replace_config(
            "/etc/clickhouse-server/config.d/server_s3_service_account.xml",
            f"""<clickhouse>
    <s3>
        <gcs_with_server_key>
            <endpoint>{data_url}/</endpoint>
            <http_client>gcp_oauth</http_client>
            <google_service_account_key>{server_key}</google_service_account_key>
        </gcs_with_server_key>
    </s3>
    <named_collections>
        <user_key_collection>
            <url>{data_url}/user.tsv</url>
            <http_client>gcp_oauth</http_client>
            <google_service_account_key>{user_key}</google_service_account_key>
        </user_key_collection>
    </named_collections>
</clickhouse>""",
        )
        server_key_node.query("SYSTEM RELOAD CONFIG")

    set_server_key(service_account_key(token_host="node"))
    assert (
        server_key_node.query(
            "SELECT count() FROM system.named_collections WHERE name = 'user_key_collection'"
        )
        == "1\n"
    )

    server_key_node.query("DROP TABLE IF EXISTS t_server_key")
    server_key_node.query(
        f"CREATE TABLE t_server_key (x UInt8) ENGINE = S3('{data_url}/server.tsv', 'TSV')",
        settings={"s3_allow_server_credentials_in_user_queries": 1},
    )

    # The opt-in session uses the server key.
    issuers, _ = issuers_of_new_assertions(
        server_key_node, "SELECT * FROM t_server_key", 1
    )
    assert SA_CLIENT_EMAIL in issuers

    # The table follows a rotation of the server key, because it did not supply the key itself.
    set_server_key(service_account_key(client_email=rotated_email, token_host="node"))
    issuers, _ = issuers_of_new_assertions(
        server_key_node, "SELECT * FROM t_server_key", 1
    )
    assert rotated_email in issuers
    assert SA_CLIENT_EMAIL not in issuers

    # A restricted session is refused and never mints a token with the server key, also after the reload.
    issuers, error = issuers_of_new_assertions(
        server_key_node, "SELECT * FROM t_server_key", 0
    )
    assert issuers == []
    assert "ACCESS_DENIED" in error

    # A key supplied by a named collection is explicit, so a restricted session still uses it.
    issuers, error = issuers_of_new_assertions(
        server_key_node,
        "SELECT * FROM s3(user_key_collection, format = 'TSV', structure = 'x UInt8')",
        0,
    )
    assert "ACCESS_DENIED" not in error
    assert issuers and set(issuers) == {user_email}

    server_key_node.query("DROP TABLE t_server_key")


def test_google_credential_layers_replace_each_other():
    """A configuration layer that supplies one Google credential mechanism replaces the other mechanism of the layer
    below it, instead of leaving an ambiguous ADC triple plus key: a key in an endpoint section over an ADC triple in
    the general `<s3>` section, and a key that takes the place of the ADC triple in the server config of an existing table.
    """
    layered_url = f"http://node:{MOCK_PORT}/layered"
    migrated_url = f"http://node:{MOCK_PORT}/migrated"
    key = service_account_key(token_host="node")
    adc_triple = """
            <google_adc_client_id>client-id</google_adc_client_id>
            <google_adc_client_secret>client-secret</google_adc_client_secret>
            <google_adc_refresh_token>refresh-token</google_adc_refresh_token>"""
    key_credential = f"""
            <google_service_account_key>{key}</google_service_account_key>"""

    def set_server_config(general_credential, migrated_credential):
        server_key_node.replace_config(
            "/etc/clickhouse-server/config.d/server_s3_service_account.xml",
            f"""<clickhouse>
    <s3>{general_credential}
        <gcs_layered>
            <endpoint>{layered_url}/</endpoint>
            <http_client>gcp_oauth</http_client>{key_credential}
        </gcs_layered>
        <gcs_migrated>
            <endpoint>{migrated_url}/</endpoint>
            <http_client>gcp_oauth</http_client>{migrated_credential}
        </gcs_migrated>
    </s3>
</clickhouse>""",
        )
        server_key_node.query("SYSTEM RELOAD CONFIG")

    # The general section supplies an ADC triple; the endpoint of `t_layered` overrides it with a key, while the
    # endpoint of `t_migrated` inherits it.
    set_server_config(adc_triple, "")
    for table, url in (("t_layered", layered_url), ("t_migrated", migrated_url)):
        server_key_node.query(f"DROP TABLE IF EXISTS {table}")
        server_key_node.query(
            f"CREATE TABLE {table} (x UInt8) ENGINE = S3('{url}/{table}.tsv', 'TSV')",
            settings={"s3_allow_server_credentials_in_user_queries": 1},
        )

    issuers, error = issuers_of_new_assertions(
        server_key_node, "SELECT * FROM t_layered", 1
    )
    assert "BAD_ARGUMENTS" not in error
    assert issuers and set(issuers) == {SA_CLIENT_EMAIL}

    # The server config moves `t_migrated` from the ADC triple to a key: the existing table must not keep the triple.
    set_server_config("", key_credential)
    issuers, error = issuers_of_new_assertions(
        server_key_node, "SELECT * FROM t_migrated", 1
    )
    assert "BAD_ARGUMENTS" not in error
    assert issuers and set(issuers) == {SA_CLIENT_EMAIL}

    server_key_node.query("DROP TABLE t_layered")
    server_key_node.query("DROP TABLE t_migrated")
