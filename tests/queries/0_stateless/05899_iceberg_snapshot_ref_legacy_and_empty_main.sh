#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# An empty Iceberg table has no snapshot. `iceberg_ref = 'main'` must read that empty state.
# Legacy metadata may omit `refs`; creating or dropping a named ref must record `main`
# at `current-snapshot-id`, because an explicit map no longer implies that branch.
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# - no-replicated-database: ALTER EXECUTE returns the command result, not replicated DDL status

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_snapshot_refs=1 --use_iceberg_metadata_files_cache=0 --async_insert=0"

TABLE="t_iceberg_ref_legacy_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
rm -rf "${TABLE_PATH}"
trap "rm -rf '${TABLE_PATH}'" EXIT

$CH --query "CREATE TABLE ${TABLE} (x Int32) ENGINE = IcebergLocal('${TABLE_PATH}') SETTINGS allow_experimental_iceberg_compaction = 0"

echo "empty_default"
$CH --query "SELECT count() FROM ${TABLE}"
echo "empty_main"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'main'"

$CH --query "INSERT INTO ${TABLE} VALUES (1)"
$CH --query "INSERT INTO ${TABLE} VALUES (2)"

old_id="$(python3 - "${TABLE_PATH}metadata" strip <<'PY'
import json, os, re, sys
d, mode = sys.argv[1], sys.argv[2]
latest = max(int(m.group(1)) for f in os.listdir(d) if (m := re.fullmatch(r"v(\d+)\.metadata\.json", f)))
meta = json.load(open(os.path.join(d, f"v{latest}.metadata.json")))
if mode == "strip":
    meta.pop("refs", None)
    json.dump(meta, open(os.path.join(d, f"v{latest + 1}.metadata.json"), "w"))
    print(meta["snapshots"][0]["snapshot-id"])
elif mode == "only_named":
    meta["refs"] = {"keep": {"snapshot-id": meta["snapshots"][0]["snapshot-id"], "type": "tag"}}
    json.dump(meta, open(os.path.join(d, f"v{latest + 1}.metadata.json"), "w"))
else:
    refs = meta["refs"]
    current = meta["current-snapshot-id"]
    first = meta["snapshots"][0]["snapshot-id"]
    if mode == "check_created":
        ok = (
            refs.get("main", {}).get("snapshot-id") == current
            and refs.get("main", {}).get("type") == "branch"
            and refs.get("old", {}).get("snapshot-id") == first
            and refs.get("old", {}).get("type") == "tag"
            and set(refs) == {"main", "old"}
        )
    elif mode == "check_dropped":
        ok = (
            refs.get("main", {}).get("snapshot-id") == current
            and refs.get("main", {}).get("type") == "branch"
            and "old" not in refs
        )
    elif mode == "check_drop_seeded":
        ok = (
            refs.get("main", {}).get("snapshot-id") == current
            and refs.get("main", {}).get("type") == "branch"
            and "keep" not in refs
        )
    else:
        raise SystemExit(f"unknown mode {mode}")
    print(1 if ok else 0)
PY
)"

$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'old', type = 'tag', snapshot_id = ${old_id})" > /dev/null

echo "created_main"
python3 - "${TABLE_PATH}metadata" check_created <<'PY'
import json, os, re, sys
d, mode = sys.argv[1], sys.argv[2]
latest = max(int(m.group(1)) for f in os.listdir(d) if (m := re.fullmatch(r"v(\d+)\.metadata\.json", f)))
meta = json.load(open(os.path.join(d, f"v{latest}.metadata.json")))
refs = meta["refs"]
current = meta["current-snapshot-id"]
first = meta["snapshots"][0]["snapshot-id"]
if mode == "check_created":
    ok = (
        refs.get("main", {}).get("snapshot-id") == current
        and refs.get("main", {}).get("type") == "branch"
        and refs.get("old", {}).get("snapshot-id") == first
        and refs.get("old", {}).get("type") == "tag"
        and set(refs) == {"main", "old"}
    )
elif mode == "check_dropped":
    ok = (
        refs.get("main", {}).get("snapshot-id") == current
        and refs.get("main", {}).get("type") == "branch"
        and "old" not in refs
    )
elif mode == "check_drop_seeded":
    ok = (
        refs.get("main", {}).get("snapshot-id") == current
        and refs.get("main", {}).get("type") == "branch"
        and "keep" not in refs
    )
else:
    raise SystemExit(f"unknown mode {mode}")
print(1 if ok else 0)
PY

echo "read_main"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'main'"
echo "read_old"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'old'"

$CH --query "ALTER TABLE ${TABLE} EXECUTE drop_snapshot_ref(name = 'old')" > /dev/null

echo "dropped_keeps_main"
python3 - "${TABLE_PATH}metadata" check_dropped <<'PY'
import json, os, re, sys
d, mode = sys.argv[1], sys.argv[2]
latest = max(int(m.group(1)) for f in os.listdir(d) if (m := re.fullmatch(r"v(\d+)\.metadata\.json", f)))
meta = json.load(open(os.path.join(d, f"v{latest}.metadata.json")))
refs = meta["refs"]
current = meta["current-snapshot-id"]
if mode == "check_dropped":
    ok = (
        refs.get("main", {}).get("snapshot-id") == current
        and refs.get("main", {}).get("type") == "branch"
        and "old" not in refs
    )
elif mode == "check_drop_seeded":
    ok = (
        refs.get("main", {}).get("snapshot-id") == current
        and refs.get("main", {}).get("type") == "branch"
        and "keep" not in refs
    )
else:
    raise SystemExit(f"unknown mode {mode}")
print(1 if ok else 0)
PY

echo "read_main_after_drop"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'main'"

python3 - "${TABLE_PATH}metadata" only_named <<'PY'
import json, os, re, sys
d = sys.argv[1]
latest = max(int(m.group(1)) for f in os.listdir(d) if (m := re.fullmatch(r"v(\d+)\.metadata\.json", f)))
meta = json.load(open(os.path.join(d, f"v{latest}.metadata.json")))
meta["refs"] = {"keep": {"snapshot-id": meta["snapshots"][0]["snapshot-id"], "type": "tag"}}
json.dump(meta, open(os.path.join(d, f"v{latest + 1}.metadata.json"), "w"))
PY

$CH --query "ALTER TABLE ${TABLE} EXECUTE drop_snapshot_ref(name = 'keep')" > /dev/null

echo "drop_seeds_main"
python3 - "${TABLE_PATH}metadata" check_drop_seeded <<'PY'
import json, os, re, sys
d = sys.argv[1]
latest = max(int(m.group(1)) for f in os.listdir(d) if (m := re.fullmatch(r"v(\d+)\.metadata\.json", f)))
meta = json.load(open(os.path.join(d, f"v{latest}.metadata.json")))
refs = meta["refs"]
current = meta["current-snapshot-id"]
ok = (
    refs.get("main", {}).get("snapshot-id") == current
    and refs.get("main", {}).get("type") == "branch"
    and "keep" not in refs
)
print(1 if ok else 0)
PY

echo "read_main_after_seeded_drop"
$CH --query "SELECT count() FROM ${TABLE} SETTINGS iceberg_ref = 'main'"

$CH --query "DROP TABLE ${TABLE}"
rm -rf "${TABLE_PATH}"
