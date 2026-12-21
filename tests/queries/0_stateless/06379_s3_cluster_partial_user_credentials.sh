#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `s3Cluster` table function is not compiled into the fast-test build.
#
# `s3_allow_server_credentials_in_user_queries = 0` (the default; documented in
# src/Core/Settings.cpp) forbids S3 access that originates from user SQL to resolve the
# server's own credentials. Only a *complete* user-supplied credential lifts the restriction:
# a full AWS key pair, or, for `http_client = 'gcp_oauth'`, a full Google ADC triple
# (google_adc_client_id + google_adc_client_secret + google_adc_refresh_token) or a
# google_service_account_key -- see the `gcp_oauth` rules in src/IO/S3/PocoHTTPClient.cpp.
#
# 04325_s3_user_credentials_hardening covers the single-node `s3` function with credentials
# that are either complete or absent. This test covers the two cases it does not: the
# distributed `s3Cluster` form (whose initiator builds an S3 client of its own, so the guard
# has to hold there too) and credentials that are only *half* supplied. A half-supplied
# credential must not count as explicit and silently let the server's own identity sign the
# query's requests.
#
# Every case below is refused while the S3 client is built, so no request leaves the process
# and the loopback URLs are never contacted. Named collection names are qualified with
# `$CLICKHOUSE_DATABASE` (they are global) so parallel invocations do not collide.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="$CLICKHOUSE_DATABASE"

NC_HALF_KEY="s3_half_key_${DB}"
NC_ADC_NO_SECRET="s3_adc_no_secret_${DB}"
NC_ADC_NO_TOKEN="s3_adc_no_token_${DB}"

cleanup() {
    $CLICKHOUSE_CLIENT -m -q "
        DROP NAMED COLLECTION IF EXISTS ${NC_HALF_KEY};
        DROP NAMED COLLECTION IF EXISTS ${NC_ADC_NO_SECRET};
        DROP NAMED COLLECTION IF EXISTS ${NC_ADC_NO_TOKEN};
    " > /dev/null
}

trap cleanup EXIT
cleanup

# ${NC_HALF_KEY} asks for the server's environment credentials and offers an access key id
# without a secret access key. (`use_environment_credentials` is spelled out because the
# functional-test server configuration turns it off globally, see
# tests/config/config.d/disable_s3_env_credentials.xml.)
#
# The two ADC collections are each missing one member of the triple and carry no
# google_service_account_key, so neither is a credential the user fully supplied. Neither may be
# completed from the server's GCP identity: ${NC_ADC_NO_SECRET} keeps a refresh token, so its
# values survive to the credential guard and are refused there as an incomplete triple, while
# ${NC_ADC_NO_TOKEN} has no refresh token at all, so its values are dropped as server-managed
# material beforehand and `gcp_oauth` is then refused as a client asking for the server's
# credentials. Both must end in the same refusal.
$CLICKHOUSE_CLIENT -m -q "
    CREATE NAMED COLLECTION ${NC_HALF_KEY} AS
        url = 'http://localhost:11111/test/${DB}_missing.tsv',
        access_key_id = 'access_key', use_environment_credentials = 1;
    CREATE NAMED COLLECTION ${NC_ADC_NO_SECRET} AS
        url = 'http://localhost:11111/test/${DB}_missing.tsv', http_client = 'gcp_oauth',
        google_adc_client_id = 'id', google_adc_refresh_token = 'token';
    CREATE NAMED COLLECTION ${NC_ADC_NO_TOKEN} AS
        url = 'http://localhost:11111/test/${DB}_missing.tsv', http_client = 'gcp_oauth',
        google_adc_client_id = 'id', google_adc_client_secret = 'secret';
" > /dev/null

# All three cases are batched into one client call; each `-- { serverError ... }` hint is
# validated on its own, and the `SELECT` in front of it shows that the case was reached.
$CLICKHOUSE_CLIENT -m -q "
    SELECT 'aws_key_pair_without_secret_access_key';
    SELECT * FROM s3Cluster('test_shard_localhost', ${NC_HALF_KEY}, format = 'TSV', structure = 'x UInt8')
        SETTINGS s3_allow_server_credentials_in_user_queries = 0; -- { serverError ACCESS_DENIED }

    SELECT 'gcp_adc_without_client_secret';
    SELECT * FROM s3Cluster('test_shard_localhost', ${NC_ADC_NO_SECRET}, format = 'TSV', structure = 'x UInt8')
        SETTINGS s3_allow_server_credentials_in_user_queries = 0; -- { serverError ACCESS_DENIED }

    SELECT 'gcp_adc_without_refresh_token';
    SELECT * FROM s3Cluster('test_shard_localhost', ${NC_ADC_NO_TOKEN}, format = 'TSV', structure = 'x UInt8')
        SETTINGS s3_allow_server_credentials_in_user_queries = 0; -- { serverError ACCESS_DENIED }
"
