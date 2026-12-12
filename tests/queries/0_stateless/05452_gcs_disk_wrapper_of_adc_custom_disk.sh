#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: exercises the `disk(...)` dynamic disk function, not compiled into the fast-test build.
#
# A wrapper disk (`encrypted`, `cache`) reuses an existing disk named by its `disk` field together with its
# authenticated client. When a session with `s3_allow_server_credentials_in_user_queries = 1` has created a
# native GCS custom disk that uses Application Default Credentials, a restricted session must not be able to
# borrow the server's identity by wrapping that disk. Wrapping an anonymous native GCS disk stays allowed.
# The disks are `readonly` with `skip_access_check`, so creating a table sends no request.
# A disk with `read_only = 1` is checked as well: it is a read-only wrapper around the object storage disk, and only
# the wrapper is marked as a custom disk.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="$CLICKHOUSE_DATABASE"

# `t_encrypted` names `${DB}_anonymous`, a disk that only `t_anonymous` defines, so it cannot be loaded after a restart
# if the stress test leaves it behind (an ignored DROP, a fuzzed copy, a test stopped midway). The tables live in a
# Memory database, which keeps no metadata on disk; the fuzzer is off so it does not copy that database either.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --ast_fuzzer_any_query=0"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${CLICKHOUSE_DATABASE_1}; CREATE DATABASE ${CLICKHOUSE_DATABASE_1} ENGINE = Memory" || exit 1
CLICKHOUSE_CLIENT=${CLICKHOUSE_CLIENT/--database=$CLICKHOUSE_DATABASE/--database=$CLICKHOUSE_DATABASE_1}

$CLICKHOUSE_CLIENT --use_native_gcs=1 --s3_allow_server_credentials_in_user_queries=1 -m -q "
    CREATE TABLE t_adc (x UInt8) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS disk = disk(name = '${DB}_adc', type = gcs,
        endpoint = 'https://storage.googleapis.com/bucket-05452/${DB}_adc/', readonly = 1, skip_access_check = 1);
    CREATE TABLE t_adc_ro (x UInt8) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS disk = disk(name = '${DB}_adc_ro', type = gcs,
        endpoint = 'https://storage.googleapis.com/bucket-05452/${DB}_adc_ro/', read_only = 1, readonly = 1,
        skip_access_check = 1);
    CREATE TABLE t_anonymous (x UInt8) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS disk = disk(name = '${DB}_anonymous', type = gcs,
        endpoint = 'https://storage.googleapis.com/bucket-05452/${DB}_anonymous/', no_sign_request = 1,
        readonly = 1, skip_access_check = 1);
"

$CLICKHOUSE_CLIENT --s3_allow_server_credentials_in_user_queries=0 -m -q "
    CREATE TABLE t_encrypted (x UInt8) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS disk = disk(type = encrypted, disk = '${DB}_adc', path = 'encrypted/', key = '0123456789012345'); -- { serverError ACCESS_DENIED }
    CREATE TABLE t_cache (x UInt8) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS disk = disk(type = cache, disk = '${DB}_adc', path = '${DB}_cache/', max_size = '1Mi'); -- { serverError ACCESS_DENIED }
    CREATE TABLE t_encrypted (x UInt8) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS disk = disk(type = encrypted, disk = '${DB}_adc_ro', path = 'encrypted/', key = '0123456789012345'); -- { serverError ACCESS_DENIED }
    CREATE TABLE t_encrypted (x UInt8) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS disk = disk(type = encrypted, disk = '${DB}_anonymous', path = 'encrypted/', key = '0123456789012345');
    SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name;
"

$CLICKHOUSE_CLIENT -q "DROP DATABASE ${CLICKHOUSE_DATABASE_1}"
# Temporary line to make the flaky check run this test.
