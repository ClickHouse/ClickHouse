#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-replicated-database: with a replicated access storage, the entity serialization round trip widens
#   `GRANT READ ON AZURE(...)` to an unfiltered `READ, WRITE ON AZURE` (see issue #111402), so nothing is denied.

# The name of an external Azure blob is matched literally with the filter of a `READ ON AZURE` grant:
# `granted%2Fx` is not a blob below `granted/`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROOT="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
TABLE="t_${CLICKHOUSE_DATABASE}"
USER="u_${CLICKHOUSE_DATABASE}"
trap 'rm -rf "${ROOT}"; ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${USER}"' EXIT

$CLICKHOUSE_CLIENT -q "CREATE TABLE ${TABLE} (x Int32) ENGINE = IcebergLocal('${ROOT}/')"
$CLICKHOUSE_CLIENT --allow_insert_into_iceberg=1 -q "INSERT INTO ${TABLE} VALUES (1)"
$CLICKHOUSE_CLIENT --allow_insert_into_iceberg=1 -q "INSERT INTO ${TABLE} VALUES (2)"

# Replaces the paths of the two data files in the manifests with paths of the same length, which keeps the Avro framing.
python3 - "${ROOT}" <<'PY'
import pathlib
import sys

root = pathlib.Path(sys.argv[1])
prefixes = [b"abfs://container@acc/granted/", b"abfs://container@acc/granted%2F"]
data_files = sorted((root / "data").rglob("*.parquet"))
assert len(data_files) == len(prefixes), data_files
for data_file, prefix in zip(data_files, prefixes):
    old = str(data_file).encode()
    new = prefix + b"x" * (len(old) - len(prefix) - len(b".parquet")) + b".parquet"
    assert len(new) == len(old), old
    manifests = [m for m in (root / "metadata").glob("*.avro") if old in m.read_bytes()]
    assert manifests, old
    for manifest in manifests:
        manifest.write_bytes(manifest.read_bytes().replace(old, new))
PY

$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${USER}"
$CLICKHOUSE_CLIENT -q "CREATE USER ${USER}"
$CLICKHOUSE_CLIENT -q "GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.${TABLE} TO ${USER}"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON system.iceberg_files TO ${USER}"

list_files()
{
    $CLICKHOUSE_CLIENT --user "${USER}" --use_iceberg_metadata_files_cache 0 -q "
        SELECT replaceRegexpOne(file_path, 'x+\\.parquet$', 'x.parquet') AS path FROM system.iceberg_files
        WHERE database = '${CLICKHOUSE_DATABASE}' AND table = '${TABLE}' ORDER BY path"
}

echo "--- grant on granted/"
$CLICKHOUSE_CLIENT -q "GRANT READ ON AZURE('https://acc.blob.core.windows.net/container/granted/.*') TO ${USER}"
list_files

echo "--- grant on granted%2F"
$CLICKHOUSE_CLIENT -q "REVOKE READ ON AZURE FROM ${USER}"
$CLICKHOUSE_CLIENT -q "GRANT READ ON AZURE('https://acc.blob.core.windows.net/container/granted%2F.*') TO ${USER}"
list_files

$CLICKHOUSE_CLIENT -q "DROP TABLE ${TABLE}"
