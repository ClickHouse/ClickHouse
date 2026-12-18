#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg is not in fast test

# An Iceberg `time` field added with an `initial-default` reads as that time of day in the data files written before
# it was added: both when such a file is read under its own older schema and when it is read under the schema
# that has the field, and also with setting `iceberg_time_as_int64` (microseconds since midnight).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TMP_DIR="${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${TMP_DIR}"
mkdir -p "${TMP_DIR}"
trap 'rm -rf "${TMP_DIR}"' EXIT

# Adds the next metadata version with a `time` field `t` with the default `00:00:01.5` to the table at $1.
# With $2 = `bind`, also binds every snapshot to the new schema, as if the manifests were rewritten under it.
add_time_field()
{
    python3 - "$@" <<'PY'
import copy, json, os, re, sys
table, mode = sys.argv[1], sys.argv[2]
metadata_dir = os.path.join(table, "metadata")
latest = max((f for f in os.listdir(metadata_dir) if f.endswith(".metadata.json")), key=lambda f: int(re.match(r"v?(\d+)", f).group(1)))
version = int(re.match(r"v?(\d+)", latest).group(1)) + 1
with open(os.path.join(metadata_dir, latest)) as f:
    metadata = json.load(f)
schema = copy.deepcopy(metadata["schemas"][-1])
schema["schema-id"] = metadata["current-schema-id"] + 1
field_id = metadata["last-column-id"] + 1
schema["fields"].append({"id": field_id, "name": "t", "required": False, "type": "time",
    "initial-default": "00:00:01.5", "write-default": "00:00:01.5"})
metadata["schemas"].append(schema)
metadata["current-schema-id"] = schema["schema-id"]
metadata["last-column-id"] = field_id
if mode == "bind":
    for snapshot in metadata["snapshots"]:
        snapshot["schema-id"] = schema["schema-id"]
with open(os.path.join(metadata_dir, f"v{version}.metadata.json"), "w") as f:
    json.dump(metadata, f)
PY
}

for format in Parquet ORC Avro; do
    for mode in own bind; do
        table="${TMP_DIR}/${format}_${mode}"
        ${CLICKHOUSE_LOCAL} --allow_insert_into_iceberg=1 -q "
            CREATE TABLE src (id Int32) ENGINE = IcebergLocal('${table}', '${format}') SETTINGS iceberg_format_version = 3;
            INSERT INTO src VALUES (1);" </dev/null
        add_time_field "${table}" "${mode}"
        echo "${format} ${mode}"
        ${CLICKHOUSE_LOCAL} -q "SELECT id, t, toTypeName(t) FROM icebergLocal('${table}')" </dev/null
        ${CLICKHOUSE_LOCAL} -q "SELECT id, t, toTypeName(t) FROM icebergLocal('${table}') SETTINGS iceberg_time_as_int64 = 1" </dev/null
    done
done
