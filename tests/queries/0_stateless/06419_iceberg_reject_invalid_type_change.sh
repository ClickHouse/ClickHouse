#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: `IcebergLocal` needs the USE_AVRO build option.

# Narrowing `long` to `int` is not a valid Iceberg type promotion. Reading a data file written before
# such a schema change must fail instead of returning the old values truncated to the new type.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_DIR="${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${TABLE_DIR}"
trap 'rm -rf "${TABLE_DIR}"' EXIT

LOCAL="${CLICKHOUSE_LOCAL} --allow_insert_into_iceberg=1"

# Writes a table with one row, then adds a schema where the `long` in `v` is an `int`.
# $1 is the table directory, $2 the type of `v`, $3 the path to the `long` in the type of `v`, $4 the value of `v`.
make_table()
{
    mkdir -p "$1"
    ${LOCAL} --query "
        CREATE TABLE t (id Int32, v $2) ENGINE = IcebergLocal('$1', 'Parquet');
        INSERT INTO t SELECT 1, CAST($4 AS $2);
    "
    python3 - "$1metadata" "$3" <<'PYTHON'
import copy, glob, json, os, re, sys

metadata_dir, path = sys.argv[1], sys.argv[2]
version = lambda p: int(re.search(r"v(\d+)\.metadata\.json$", p).group(1))
latest = max(glob.glob(os.path.join(metadata_dir, "v*.metadata.json")), key=version)
with open(latest) as f:
    metadata = json.load(f)

schema = copy.deepcopy(metadata["schemas"][0])
schema["schema-id"] = 1
holder = next(field for field in schema["fields"] if field["name"] == "v")
keys = [int(key) if key.isdigit() else key for key in path.split("/")]
for key in keys[:-1]:
    holder = holder[key]
assert holder[keys[-1]] == "long"
holder[keys[-1]] = "int"
metadata["schemas"].append(schema)
metadata["current-schema-id"] = 1
metadata["last-updated-ms"] += 60000

with open(os.path.join(metadata_dir, f"v{version(latest) + 1}.metadata.json"), "w") as f:
    json.dump(metadata, f)
PYTHON
}

make_table "${TABLE_DIR}/top/" "Int64" "type" "5000000000"
make_table "${TABLE_DIR}/nested/" "Tuple(x Int64)" "type/fields/0/type" "tuple(5000000000)"

# 705032704 is 5000000000 truncated to `int`, printed if the change is not rejected.
for table in top nested; do
    echo "--- ${table}"
    ${LOCAL} --query "
        CREATE TABLE t ENGINE = IcebergLocal('${TABLE_DIR}/${table}/', 'Parquet');
        SELECT v FROM t;
    " 2>&1 | grep -o -m1 -e 'ICEBERG_SPECIFICATION_VIOLATION' -e '705032704'
done
