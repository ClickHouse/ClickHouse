#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: `IcebergLocal` needs the USE_AVRO build option.

# Changing a nested Iceberg type to a primitive one, or a list to a struct, is not a valid schema change.
# Reading a data file written before such a change must fail with ICEBERG_SPECIFICATION_VIOLATION.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_DIR="${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${TABLE_DIR}"
trap 'rm -rf "${TABLE_DIR}"' EXIT

LOCAL="${CLICKHOUSE_LOCAL} --allow_insert_into_iceberg=1"

${LOCAL} --query "
    CREATE TABLE st (id Int32, v Tuple(x Tuple(y Int32))) ENGINE = IcebergLocal('${TABLE_DIR}/st/', 'Parquet');
    INSERT INTO st SELECT 1, tuple(tuple(42));
    CREATE TABLE li (id Int32, v Array(Int32)) ENGINE = IcebergLocal('${TABLE_DIR}/li/', 'Parquet');
    INSERT INTO li VALUES (1, [42]);
"

# Adds a schema where the struct field `x` of `v` in `st` is `int`, and `v` in `li` is a struct.
python3 - "${TABLE_DIR}" <<'PYTHON'
import copy, glob, json, os, re, sys

version = lambda p: int(re.search(r"v(\d+)\.metadata\.json$", p).group(1))
for table in ("st", "li"):
    metadata_dir = os.path.join(sys.argv[1], table, "metadata")
    latest = max(glob.glob(os.path.join(metadata_dir, "v*.metadata.json")), key=version)
    with open(latest) as f:
        metadata = json.load(f)

    schema = copy.deepcopy(metadata["schemas"][0])
    schema["schema-id"] = 1
    field = next(field for field in schema["fields"] if field["name"] == "v")
    if table == "st":
        field["type"]["fields"][0]["type"] = "int"
    else:
        field["type"] = {"type": "struct", "fields": [{"id": 4, "name": "x", "required": False, "type": "int"}]}
    metadata["schemas"].append(schema)
    metadata["current-schema-id"] = 1
    metadata["last-column-id"] = max(metadata["last-column-id"], 4)
    metadata["last-updated-ms"] += 60000

    with open(os.path.join(metadata_dir, f"v{version(latest) + 1}.metadata.json"), "w") as f:
        json.dump(metadata, f)
PYTHON

for table in st li; do
    echo "--- ${table}"
    ${LOCAL} --query "
        CREATE TABLE t ENGINE = IcebergLocal('${TABLE_DIR}/${table}/', 'Parquet');
        SELECT v FROM t;
    " 2>&1 | grep -o -m1 -e 'ICEBERG_SPECIFICATION_VIOLATION' -e 'POCO_EXCEPTION' -e 'BAD_GET'
done
