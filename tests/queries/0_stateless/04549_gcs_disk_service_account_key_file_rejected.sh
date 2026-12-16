#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: exercises the `disk(...)` dynamic disk function, not compiled into the fast-test build.
#
# Verify that a dynamic GCS disk created from user SQL cannot use `service_account_key_file` to make the
# server read an arbitrary local file path supplied by the query: `getDiskConfigurationFromAST.cpp` must
# reject it outright (this check does not depend on `USE_GOOGLE_CLOUD`, since it runs on the AST before the
# disk is handed to the object storage factory). The rejection must also cover a backend whose type may
# come from an `include` and could resolve to `gcs`. An inline `service_account_key` (not a path) must still be
# allowed by this check.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="$CLICKHOUSE_DATABASE"
TABLE="gcs_key_file_${DB}"
DISK="gcs_key_file_disk_${DB}"

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE ${TABLE} (x UInt8) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS disk = disk(name = '${DISK}_a', type = gcs,
        endpoint = 'https://storage.googleapis.com/${DB}_a/',
        service_account_key_file = '/etc/passwd'); -- { serverError ACCESS_DENIED }
    CREATE TABLE ${TABLE} (x UInt8) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS disk = disk(name = '${DISK}_b', type = object_storage, object_storage_type = gcs,
        endpoint = 'https://storage.googleapis.com/${DB}_b/',
        service_account_key_file = '/etc/passwd'); -- { serverError ACCESS_DENIED }
"

# `ObjectStorageFactory` selects the backend by `object_storage_type` whenever it is present, under any disk
# type that uses the shared object storage creator, so these aliases with `object_storage_type = gcs` are
# native GCS disks as well and must be rejected the same way.
$CLICKHOUSE_CLIENT --use_native_gcs=1 -m -q "
    CREATE TABLE ${TABLE} (x UInt8) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS disk = disk(name = '${DISK}_lbs', type = local_blob_storage, object_storage_type = gcs,
        endpoint = 'https://storage.googleapis.com/${DB}_lbs/',
        service_account_key_file = '/etc/passwd'); -- { serverError ACCESS_DENIED }
    CREATE TABLE ${TABLE} (x UInt8) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS disk = disk(name = '${DISK}_s3t', type = s3, object_storage_type = gcs,
        endpoint = 'https://storage.googleapis.com/${DB}_s3t/',
        service_account_key_file = '/etc/passwd'); -- { serverError ACCESS_DENIED }
"

# `include` resolves named nodes from the server-side substitutions file only after these checks run, so a
# disk with an `include` that is not provably non-GCS is treated as potentially GCS: the included configuration
# could supply `type = gcs`, making the server open the `service_account_key_file` from the AST. It is
# rejected on the AST (before the include is even resolved), so it is safe in every build type. The
# complementary case -- the key file or credential fields coming from the included configuration itself --
# is guarded post-resolution by `validateResolvedGCSDiskCredentials`, which needs a real include target.
$CLICKHOUSE_CLIENT --dynamic_disk_allow_include=1 -m -q "
    CREATE TABLE ${TABLE} (x UInt8) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS disk = disk(name = '${DISK}_incl', include = '${DB}_gcs_disk',
        service_account_key_file = '/etc/passwd'); -- { serverError ACCESS_DENIED }
"

# Positive control: an inline `service_account_key` (not a path) must not be rejected by this check. Unlike
# the negative cases above (which are rejected on the AST, before any object storage is created), this
# config passes the check and proceeds to construct the native GCS backend. Table creation then still fails
# for an unrelated reason (no live GCS endpoint here), but that failure must not be `ACCESS_DENIED`.
#
# This runs in every build type: the bundled `nlohmann/json.hpp` that google-cloud-cpp parses JSON with is
# patched at configure time (`contrib/nlohmann-json-cmake/CMakeLists.txt`) to stop calling `localeconv`,
# which `base/harmful/harmful.c` traps in a `DEBUG_OR_SANITIZER_BUILD`.
out="$($CLICKHOUSE_CLIENT -q "
    CREATE TABLE ${TABLE} (x UInt8) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS disk = disk(name = '${DISK}_c', type = gcs,
        endpoint = 'https://storage.googleapis.com/${DB}_c/',
        service_account_key = '{}', skip_access_check = 1)" 2>&1)"
if echo "${out}" | grep -q "(ACCESS_DENIED)"; then
    echo "inline_key: fail (${out//$'\n'/ })"
else
    echo "inline_key: pass"
fi

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${TABLE}"
