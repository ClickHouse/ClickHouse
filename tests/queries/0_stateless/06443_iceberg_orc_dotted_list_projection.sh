#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg is not in fast test

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

TMP_DIR=$(mktemp -d "${CLICKHOUSE_USER_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}.XXXXXX")
trap 'rm -rf "${TMP_DIR}"' EXIT

${CLICKHOUSE_LOCAL} -q "
    SET allow_insert_into_iceberg = 1;
    CREATE TABLE seed (id Int32, l Array(Tuple(a Int32, b Int32)), \`l.x\` Int64, sibling Int64)
        ENGINE = IcebergLocal('${TMP_DIR}/lake/', 'ORC');
    INSERT INTO seed VALUES (1, [(11, 22), (33, 44)], 7, 9);
"

# Rename the element and a separate top-level column without changing field IDs or rewriting the ORC file.
python3 - "${TMP_DIR}/lake/metadata" <<'PY'
import copy
import json
import sys
from pathlib import Path

directory = Path(sys.argv[1])
version = max(int(p.name.split(".")[0][1:]) for p in directory.glob("v*.metadata.json"))
metadata = json.loads((directory / f"v{version}.metadata.json").read_text())
schema = copy.deepcopy(metadata["schemas"][-1])
fields = {field["name"]: field for field in schema["fields"]}
elements = {field["name"]: field for field in fields["l"]["type"]["element"]["fields"]}
elements["b"]["name"] = "c"
fields["sibling"]["name"] = "l.y"
# Add an independent dotted column and a genuine list element, both absent from the file.
metadata["last-column-id"] += 1
schema["fields"].append({"id": metadata["last-column-id"], "name": "l.z", "required": False, "type": "long"})
metadata["last-column-id"] += 1
fields["l"]["type"]["element"]["fields"].append({"id": metadata["last-column-id"], "name": "d", "required": False, "type": "int"})
schema["schema-id"] = max(s["schema-id"] for s in metadata["schemas"]) + 1
metadata["schemas"].append(schema)
metadata["current-schema-id"] = schema["schema-id"]
metadata["last-updated-ms"] += 1
for snapshot in metadata["snapshots"]:
    snapshot["schema-id"] = schema["schema-id"]
(directory / f"v{version + 1}.metadata.json").write_text(json.dumps(metadata))
PY

${CLICKHOUSE_LOCAL} -q "
    SELECT l.c FROM icebergLocal('${TMP_DIR}/lake/');
    SELECT l.c, \`l.x\` FROM icebergLocal('${TMP_DIR}/lake/');
    SELECT \`l.x\`, l.c FROM icebergLocal('${TMP_DIR}/lake/');
    SELECT l.c, \`l.y\` FROM icebergLocal('${TMP_DIR}/lake/');
    SELECT l.c, \`l.z\` FROM icebergLocal('${TMP_DIR}/lake/');
    SELECT l.c, l.d, \`l.z\` FROM icebergLocal('${TMP_DIR}/lake/');
"
