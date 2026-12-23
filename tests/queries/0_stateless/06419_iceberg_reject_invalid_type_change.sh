#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: `IcebergLocal` needs the USE_AVRO build option.

# Narrowing `long` to `int` is not a valid Iceberg type promotion. Reading a data file written before
# such a schema change must fail instead of returning the old values truncated to the new type.
# `fixed[04]` is another spelling of `fixed[4]` and is read as before, while changing it to `fixed[3]` is rejected.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_DIR="${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${TABLE_DIR}"
trap 'rm -rf "${TABLE_DIR}"' EXIT

LOCAL="${CLICKHOUSE_LOCAL} --allow_insert_into_iceberg=1"

# Sets the type at path $3 in the type of `v` to $4 in the latest metadata file of directory $1.
# With $2 = 0 it edits the first schema in place, with $2 = 1 it adds a schema with the edited type.
set_type()
{
    python3 - "$@" <<'PYTHON'
import copy, glob, json, os, re, sys

metadata_dir, schema_id, path, new_type = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
version = lambda p: int(re.search(r"v(\d+)\.metadata\.json$", p).group(1))
latest = max(glob.glob(os.path.join(metadata_dir, "v*.metadata.json")), key=version)
with open(latest) as f:
    metadata = json.load(f)

schema = metadata["schemas"][0] if schema_id == 0 else copy.deepcopy(metadata["schemas"][0])
holder = next(field for field in schema["fields"] if field["name"] == "v")
keys = [int(key) if key.isdigit() else key for key in path.split("/")]
for key in keys[:-1]:
    holder = holder[key]
holder[keys[-1]] = new_type
if schema_id != 0:
    schema["schema-id"] = schema_id
    metadata["schemas"].append(schema)
    metadata["current-schema-id"] = schema_id
    metadata["last-updated-ms"] += 60000
    latest = os.path.join(metadata_dir, f"v{version(latest) + 1}.metadata.json")

with open(latest, "w") as f:
    json.dump(metadata, f)
PYTHON
}

# Writes a table with one row where the type at path $3 in the type of `v` is $5, then adds a schema where it is $6.
# $1 is the table directory, $2 the type of `v` in CREATE, $4 the value of `v`.
# CREATE can't declare `fixed[N]`, so the first schema is edited before the insert.
make_table()
{
    mkdir -p "$1"
    ${LOCAL} --query "CREATE TABLE t (id Int32, v $2) ENGINE = IcebergLocal('$1', 'Parquet');"
    set_type "$1metadata" 0 "$3" "$5"
    ${LOCAL} --query "
        CREATE TABLE t ENGINE = IcebergLocal('$1', 'Parquet');
        INSERT INTO t SELECT 1, CAST($4 AS $2);
    "
    set_type "$1metadata" 1 "$3" "$6"
}

make_table "${TABLE_DIR}/top/" "Int64" "type" "5000000000" "long" "int"
make_table "${TABLE_DIR}/nested/" "Tuple(x Int64)" "type/fields/0/type" "tuple(5000000000)" "long" "int"
make_table "${TABLE_DIR}/fixed_same/" "String" "type" "'abcd'" "fixed[4]" "fixed[04]"
make_table "${TABLE_DIR}/fixed_shorter/" "String" "type" "'abcd'" "fixed[4]" "fixed[3]"

# 705032704 is 5000000000 truncated to `int`, printed if the change is not rejected; `abcd` is printed if `fixed[04]` is read as `fixed[4]`.
for table in top nested fixed_same fixed_shorter; do
    echo "--- ${table}"
    ${LOCAL} --query "
        CREATE TABLE t ENGINE = IcebergLocal('${TABLE_DIR}/${table}/', 'Parquet');
        SELECT v FROM t;
    " 2>&1 | grep -o -m1 -e 'ICEBERG_SPECIFICATION_VIOLATION' -e '705032704' -e 'abcd'
done
