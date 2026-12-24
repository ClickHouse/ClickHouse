#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `s3` table function is not in the fast-test build.
#
# `use_environment_credentials = true/false` in an S3 named collection (stored, or passed as an
# override) means the same as `1/0`. Under the default `s3_allow_server_credentials_in_user_queries = 0`,
# `true` without keys is refused with ACCESS_DENIED, while `false` reads anonymously and fails with
# S3_ERROR on the missing object (see 04325_s3_user_credentials_hardening for the numeric spelling).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="$CLICKHOUSE_DATABASE"

NC_TRUE="s3_env_true_${DB}"
NC_FALSE="s3_env_false_${DB}"
NC_URL="s3_env_url_${DB}"
NC_KEYS="s3_env_keys_${DB}"

cleanup() {
    $CLICKHOUSE_CLIENT -m -q "
        DROP NAMED COLLECTION IF EXISTS ${NC_TRUE};
        DROP NAMED COLLECTION IF EXISTS ${NC_FALSE};
        DROP NAMED COLLECTION IF EXISTS ${NC_URL};
        DROP NAMED COLLECTION IF EXISTS ${NC_KEYS};
    " > /dev/null
}

trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -m -q "
    CREATE NAMED COLLECTION ${NC_TRUE} AS
        url = 'http://localhost:11111/test/${DB}_true.tsv', use_environment_credentials = true;
    CREATE NAMED COLLECTION ${NC_FALSE} AS
        url = 'http://localhost:11111/test/${DB}_false.tsv', use_environment_credentials = false;
    CREATE NAMED COLLECTION ${NC_URL} AS
        url = 'http://localhost:11111/test/${DB}_url.tsv';
    CREATE NAMED COLLECTION ${NC_KEYS} AS
        url = 'http://localhost:11111/test/${DB}_keys.tsv', access_key_id = 'test', secret_access_key = 'testtest',
        use_environment_credentials = true;
"

# The MinIO keys of `s3_conn` are explicit user credentials, so the last collection is allowed.
$CLICKHOUSE_CLIENT -m -q "
    SELECT * FROM s3(${NC_TRUE}, format = 'TSV', structure = 'x UInt8'); -- { serverError ACCESS_DENIED }
    SELECT * FROM s3(${NC_FALSE}, format = 'TSV', structure = 'x UInt8'); -- { serverError S3_ERROR }
    SELECT * FROM s3(${NC_URL}, use_environment_credentials = true, format = 'TSV', structure = 'x UInt8'); -- { serverError ACCESS_DENIED }
    SELECT * FROM s3(${NC_URL}, use_environment_credentials = 'true', format = 'TSV', structure = 'x UInt8'); -- { serverError ACCESS_DENIED }
    INSERT INTO FUNCTION s3(${NC_KEYS}, format = 'TSV', structure = 'x UInt8') SELECT 42 SETTINGS s3_truncate_on_insert = 1;
    SELECT * FROM s3(${NC_KEYS}, format = 'TSV', structure = 'x UInt8');
"
