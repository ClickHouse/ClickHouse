#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-replicated-database: ALTER EXECUTE returns the command result, not replicated DDL status

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./iceberg_snapshot_refs.lib
. "$CUR_DIR"/iceberg_snapshot_refs.lib

set -eo pipefail
CH="$CH --use_iceberg_metadata_files_cache=0"

TABLE="t_iceberg_ref_legacy_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
$CH --query "DROP TABLE IF EXISTS ${TABLE}"
rm -rf "${TABLE_PATH}"
trap "rm -rf '${TABLE_PATH}'" EXIT

$CH --query "CREATE TABLE ${TABLE} (x Int32) ENGINE = IcebergLocal('${TABLE_PATH}') SETTINGS allow_experimental_iceberg_compaction = 0"

echo "empty_default"
$CH --query "SELECT count() FROM ${TABLE}"
echo "empty_main"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'main'"

$CH --query "INSERT INTO ${TABLE} VALUES (1)"
$CH --query "INSERT INTO ${TABLE} VALUES (2)"

metadata()
{
    python3 - "${TABLE_PATH}metadata" "$1" <<'PY'
import json, sys
from pathlib import Path

directory, action = Path(sys.argv[1]), sys.argv[2]
version = max(int(p.name[1:].split(".")[0]) for p in directory.glob("v*.metadata.json"))
path = directory / f"v{version}.metadata.json"
meta = json.loads(path.read_text())
first = next(s["snapshot-id"] for s in meta["snapshots"] if s.get("parent-snapshot-id") in (None, -1))
main = {"type": "branch", "snapshot-id": meta["current-snapshot-id"]}
tag = {"type": "tag", "snapshot-id": first}

if action == "strip":
    meta.pop("refs", None)
    meta["metadata-log"] = None
    meta["last-updated-ms"] = 4102444800000
    print(first)
elif action == "only_named":
    meta["refs"] = {"keep": tag}
else:
    expected = {"main": main, "old": tag} if action == "created" else {"main": main}
    previous = json.loads((directory / f"v{version - 1}.metadata.json").read_text())
    history = [Path(e["metadata-file"]).name for e in meta["metadata-log"]]
    print(int(
        meta["refs"] == expected
        and meta["last-updated-ms"] > previous["last-updated-ms"]
        and history[-2:] == [f"v{version - 1}.metadata.json", path.name]
        and len(history) == len(set(history))
    ))
    sys.exit()

(directory / f"v{version + 1}.metadata.json").write_text(json.dumps(meta))
PY
}

old_id=$(metadata strip)
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'old', type = 'tag', snapshot_id = ${old_id})" > /dev/null

echo "created_main"
metadata created

echo "read_main"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'main'"
echo "read_old"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'old'"

$CH --query "ALTER TABLE ${TABLE} EXECUTE drop_snapshot_ref(name = 'old')" > /dev/null

echo "dropped_keeps_main"
metadata dropped

echo "read_main_after_drop"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'main'"

metadata only_named

$CH --query "ALTER TABLE ${TABLE} EXECUTE drop_snapshot_ref(name = 'keep')" > /dev/null

echo "drop_seeds_main"
metadata dropped

echo "read_main_after_seeded_drop"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'main'"

$CH --query "DROP TABLE ${TABLE}"
