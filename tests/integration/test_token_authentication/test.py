"""Integration test for self-hosted, server-side JWT (bearer token) authentication.

The signing key material is committed under certs/:
the public half (certs/jwks.json) is mounted into the server as a static JWKS
via configs/token_processors.xml, and the private half signs the JWTs the test presents.
A `<token>` user directory maps validated tokens to provisioned ephemeral users,
applying role mapping and common roles. Regenerate the keys with certs/generate_jwt_keys.py.

Requires `pyjwt` and `cryptography` in the integration-test image.
"""

import os
import shlex
import time

import jwt  # PyJWT
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from helpers.cluster import ClickHouseCluster

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))

KID = "test-key-1"
ISSUER = "https://idp.example.com/"
AUDIENCE = "clickhouse"
PROCESSOR = "my_idp"  # must match <processor> in configs/token_processors.xml
TOKEN_CACHE_LIFETIME = 2  # seconds; kept short so expiry/eviction is observable


def provisioned_user(sub):
    # Provisioned users are namespaced as jwt:<processor>:<subject> to avoid collisions.
    return f"jwt:{PROCESSOR}:{sub}"


with open(
    os.path.join(SCRIPT_DIR, "certs", "jwt-private-key.pem"), encoding="utf-8"
) as _f:
    _private_pem = _f.read()

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "node",
    main_configs=["configs/token_processors.xml", "certs/jwks.json"],
    user_configs=["configs/users.xml"],
    stay_alive=True,
)


def make_token(
    sub="alice",
    roles=None,
    aud=AUDIENCE,
    iss=ISSUER,
    exp_delta=3600,
    include_email_verified=True,
    department="engineering",
    kid=KID,
    key=None,
    extra=None,
):
    now = int(time.time())
    payload = {"sub": sub, "iat": now}
    if iss is not None:  # None omits the claim entirely (iss is required)
        payload["iss"] = iss
    if aud is not None:  # None omits the claim entirely (aud is required)
        payload["aud"] = aud
    if exp_delta is not None:  # None omits the claim entirely (exp is required)
        payload["exp"] = now + exp_delta
    if roles is not None:
        payload["clickhouse:roles"] = roles
    if include_email_verified:
        payload["email_verified"] = True
    if department is not None:
        payload["department"] = department
    if extra:
        payload.update(extra)
    return jwt.encode(
        payload,
        key or _private_pem,
        algorithm="RS256",
        headers={"kid": kid, "typ": "JWT"},
    )


def http_query(query, token):
    """Runs `query` over HTTP authenticated with a bearer token; returns the raw body."""
    cmd = (
        f"echo -n {shlex.quote(query)} | "
        f"curl -s -H {shlex.quote('Authorization: Bearer ' + token)} "
        f"'http://localhost:8123/' --data-binary @-"
    )
    return instance.exec_in_container(["bash", "-c", cmd])


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        # Roles that the token's roles map to (or the common role) must already exist.
        instance.query("CREATE ROLE IF NOT EXISTS token_common_role")
        instance.query("CREATE ROLE IF NOT EXISTS ch_admin")
        yield cluster
    finally:
        cluster.shutdown()


def test_valid_token_provisions_user(started_cluster):
    token = make_token(sub="alice", roles=["idp-admins"])
    assert http_query("SELECT currentUser()", token).strip() == provisioned_user("alice")


def test_stable_uuid_and_name_across_relogin(started_cluster):
    # The provisioned name and UUID are derived from the (processor, subject) identity, so a new
    # token for the same identity (even with different roles) maps to the same user entity.
    name = provisioned_user("frank")

    http_query("SELECT 1", make_token(sub="frank", roles=["idp-admins"]))
    id1 = instance.query(
        f"SELECT id FROM system.users WHERE name = '{name}'"
    ).strip()

    http_query("SELECT 1", make_token(sub="frank", roles=["ch_admin"]))
    id2 = instance.query(
        f"SELECT id FROM system.users WHERE name = '{name}'"
    ).strip()

    assert id1 != ""
    assert id1 == id2


def test_roles_mapping_and_common_roles(started_cluster):
    # 'idp-admins' is renamed to 'ch_admin'; 'token_common_role' is always granted.
    token = make_token(sub="bob", roles=["idp-admins"])
    roles = http_query("SELECT arraySort(currentRoles())", token).strip()
    assert roles == "['ch_admin','token_common_role']"

    # Bare `ch_admin` role should still get granted
    token = make_token(sub="bob", roles=["ch_admin"])
    roles = http_query("SELECT arraySort(currentRoles())", token).strip()
    assert roles == "['ch_admin','token_common_role']"


def test_no_roles_claim_gets_only_common_role(started_cluster):
    token = make_token(sub="carol", roles=None)
    roles = http_query("SELECT arraySort(currentRoles())", token).strip()
    assert roles == "['token_common_role']"


def test_unknown_role_name_is_skipped(started_cluster):
    # 'idp-nonexistent' does not map and has no matching ClickHouse role; it is dropped,
    # leaving only the common role.
    token = make_token(sub="dave", roles=["idp-nonexistent"])
    roles = http_query("SELECT arraySort(currentRoles())", token).strip()
    assert roles == "['token_common_role']"


def test_wrong_audience_is_rejected(started_cluster):
    token = make_token(sub="alice", roles=["idp-admins"], aud="some-other-service")
    resp = http_query("SELECT currentUser()", token)
    assert "alice" not in resp
    assert "(AUTHENTICATION_FAILED)" in resp


def test_missing_exp_is_rejected(started_cluster):
    # exp is required: a token with no expiry must be refused.
    token = make_token(sub="alice", roles=["idp-admins"], exp_delta=None)
    resp = http_query("SELECT currentUser()", token)
    assert "(AUTHENTICATION_FAILED)" in resp


def test_missing_issuer_is_rejected(started_cluster):
    # iss is required.
    token = make_token(sub="alice", roles=["idp-admins"], iss=None)
    resp = http_query("SELECT currentUser()", token)
    assert "(AUTHENTICATION_FAILED)" in resp


def test_missing_audience_is_rejected(started_cluster):
    # aud is required.
    token = make_token(sub="alice", roles=["idp-admins"], aud=None)
    resp = http_query("SELECT currentUser()", token)
    assert "(AUTHENTICATION_FAILED)" in resp


def test_wrong_issuer_is_rejected(started_cluster):
    token = make_token(sub="alice", roles=["idp-admins"], iss="https://evil.example/")
    resp = http_query("SELECT currentUser()", token)
    assert "(AUTHENTICATION_FAILED)" in resp


def test_missing_required_claim_is_rejected(started_cluster):
    # The processor requires the boolean claim email_verified=true.
    token = make_token(sub="alice", roles=["idp-admins"], include_email_verified=False)
    resp = http_query("SELECT currentUser()", token)
    assert "(AUTHENTICATION_FAILED)" in resp


def test_string_claim_matches(started_cluster):
    # The processor requires the string claim department="engineering"; the default token
    # carries exactly that, so a valid token authenticates.
    token = make_token(sub="alice", roles=["idp-admins"], department="engineering")
    assert http_query("SELECT currentUser()", token).strip() == provisioned_user("alice")


def test_wrong_string_claim_is_rejected(started_cluster):
    token = make_token(sub="alice", roles=["idp-admins"], department="sales")
    resp = http_query("SELECT currentUser()", token)
    assert "(AUTHENTICATION_FAILED)" in resp


def test_claim_type_mismatch_is_rejected(started_cluster):
    # <email_verified>true</email_verified> is a boolean literal, so the string "true" must
    # NOT satisfy it — matching is by JSON type as well as value.
    token = make_token(sub="alice", roles=["idp-admins"], extra={"email_verified": "true"})
    resp = http_query("SELECT currentUser()", token)
    assert "(AUTHENTICATION_FAILED)" in resp


def test_expired_token_is_rejected(started_cluster):
    token = make_token(sub="alice", roles=["idp-admins"], exp_delta=-10)
    resp = http_query("SELECT currentUser()", token)
    assert "(USER_EXPIRED)" in resp


def test_unknown_kid_is_rejected(started_cluster):
    token = make_token(sub="alice", roles=["idp-admins"], kid="no-such-key")
    resp = http_query("SELECT currentUser()", token)
    assert "(AUTHENTICATION_FAILED)" in resp


def test_token_signed_by_wrong_key_is_rejected(started_cluster):
    other_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    other_pem = other_key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()
    # Reuse the trusted KID but sign with a foreign key: signature verification must fail.
    token = make_token(sub="alice", roles=["idp-admins"], key=other_pem)
    resp = http_query("SELECT currentUser()", token)
    assert "(AUTHENTICATION_FAILED)" in resp


def test_provisioned_user_profile_is_applied(started_cluster):
    # The token directory pins <default_profile>token_readonly</default_profile> (readonly=1),
    # so a write must be refused for a provisioned user.
    token = make_token(sub="erin", roles=["idp-admins"])
    resp = http_query("CREATE TABLE should_fail (x UInt8) ENGINE = Memory", token)
    assert "Not enough privileges" in resp
