#!/usr/bin/env bash
# Tags: no-fasttest

# `OPTIMIZE TABLE` on an Iceberg table commits one `replace` snapshot on top of the current one: earlier snapshots,
# table-level metadata and files stay as they were. https://github.com/ClickHouse/ClickHouse/issues/123982

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The cloud build does not run this compaction path.
IS_CLOUD=$(${CLICKHOUSE_CLIENT} --query "SELECT value FROM system.build_options WHERE name = 'CLICKHOUSE_CLOUD'")
if [[ "${IS_CLOUD}" = "1" ]]; then
    cat "${CUR_DIR}/$(basename "${BASH_SOURCE[0]}" .sh).reference"
    exit 0
fi

BASE="${CLICKHOUSE_USER_FILES}/lakehouses/${CLICKHOUSE_DATABASE}_05325"
rm -rf "${BASE}"

CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --mutations_sync=2 --use_iceberg_metadata_files_cache=0"
OPTIMIZE="${CH} --allow_experimental_iceberg_compaction=1"

latest_version() { ls "$1/metadata" | grep -oE '^v[0-9]+\.metadata\.json$' | grep -oE '[0-9]+' | sort -n | tail -1; }
latest_metadata() { echo "$1/metadata/v$(latest_version "$1").metadata.json"; }
list_files() { (cd "$1" && find . -type f | sort); }
metadata_field() { ${CH} --query "SELECT JSONExtractRaw(json, '$2') FROM file('$(latest_metadata "$1")', JSONAsString)"; }

live_files() {
    ${CH} --query "
        SELECT countIf(content = 'DATA'), countIf(content = 'POSITION_DELETE')
        FROM system.iceberg_files WHERE database = currentDatabase() AND table = '$1'"
}

# Prints the operation of the current snapshot and whether its parent is `$3`.
current_snapshot() {
    local current
    current=$(metadata_field "$1" current-snapshot-id)
    ${CH} --query "
        SELECT operation, parent_id = $3, summary['total-records'], summary['total-position-deletes']
        FROM system.iceberg_history
        WHERE database = currentDatabase() AND table = '$2' AND snapshot_id = ${current}"
}

# Prints whether the current snapshot has manifests without live files, and how many of them earlier snapshots added.
manifests_without_live_files() {
    local current manifest_list
    current=$(metadata_field "$1" current-snapshot-id)
    manifest_list=$(${CH} --query "
        SELECT JSONExtractString(arrayFirst(s -> JSONExtractInt(s, 'snapshot-id') = ${current}, JSONExtractArrayRaw(json, 'snapshots')), 'manifest-list')
        FROM file('$(latest_metadata "$1")', JSONAsString)")
    ${CH} --query "
        SELECT count() > 0, countIf(added_snapshot_id != ${current})
        FROM file('$1/metadata/$(basename "${manifest_list}")', Avro)
        WHERE added_files_count + existing_files_count = 0"
}

echo '--- partitioned table'
T1="${BASE}/t1"
${CH} --query "CREATE TABLE t1 (x Int64, p Int64) ENGINE = IcebergLocal('${T1}/', 'Parquet') PARTITION BY p"
${CH} --query "INSERT INTO t1 VALUES (1, 0), (2, 1), (3, 0), (4, 1)"
S_INSERT=$(metadata_field "${T1}" current-snapshot-id)
UUID=$(metadata_field "${T1}" table-uuid | tr -d '"')
${CH} --query "CREATE TABLE t1_by_uuid ENGINE = IcebergLocal('${T1}/', 'Parquet') SETTINGS iceberg_metadata_table_uuid = '${UUID}'"
${CH} --query "ALTER TABLE t1 DELETE WHERE x = 1"
S_DELETE=$(metadata_field "${T1}" current-snapshot-id)
VERSION_BEFORE=$(latest_version "${T1}")
TABLE_FIELDS_BEFORE="$(metadata_field "${T1}" table-uuid) $(metadata_field "${T1}" partition-specs) $(metadata_field "${T1}" properties)"
FILES_BEFORE=$(list_files "${T1}")
TIME_TRAVEL_BEFORE=$(${CH} --query "SELECT arraySort(groupArray(x)) FROM t1 SETTINGS iceberg_snapshot_id = ${S_INSERT}")

${OPTIMIZE} --query "OPTIMIZE TABLE t1" 2>&1
echo "new versions: $(( $(latest_version "${T1}") - VERSION_BEFORE ))"
TABLE_FIELDS_AFTER="$(metadata_field "${T1}" table-uuid) $(metadata_field "${T1}" partition-specs) $(metadata_field "${T1}" properties)"
echo "table fields unchanged: $([[ "${TABLE_FIELDS_BEFORE}" == "${TABLE_FIELDS_AFTER}" ]] && echo 1 || echo 0)"
echo "files removed: $(comm -23 <(echo "${FILES_BEFORE}") <(list_files "${T1}") | wc -l)"
current_snapshot "${T1}" t1 "${S_DELETE}"
live_files t1
${CH} --query "SELECT x, p FROM t1 ORDER BY x"
${CH} --query "SELECT count(), (SELECT count() FROM t1 SETTINGS optimize_trivial_count_query = 0) FROM t1"

echo '--- time travel'
echo "${TIME_TRAVEL_BEFORE}"
${CH} --query "SELECT arraySort(groupArray(x)) FROM t1 SETTINGS iceberg_snapshot_id = ${S_INSERT}"
${CH} --query "SELECT arraySort(groupArray(x)) FROM t1 SETTINGS iceberg_snapshot_id = ${S_DELETE}"

echo '--- pinned table uuid'
${CH} --query "SELECT arraySort(groupArray(x)) FROM t1_by_uuid"

echo '--- second round'
${CH} --query "INSERT INTO t1 VALUES (5, 0)"
${CH} --query "ALTER TABLE t1 DELETE WHERE x = 2"
${OPTIMIZE} --query "OPTIMIZE TABLE t1" 2>&1
${CH} --query "SELECT arraySort(groupArray(x)) FROM t1"
live_files t1
# A manifest with only `DELETED` entries is listed by the snapshot that deleted the files, not by the later ones.
manifests_without_live_files "${T1}"

echo '--- after OPTIMIZE ... MANIFEST'
T2="${BASE}/t2"
${CH} --query "CREATE TABLE t2 (x Int64) ENGINE = IcebergLocal('${T2}/', 'Parquet')"
${CH} --query "INSERT INTO t2 VALUES (1), (2), (3)"
${CH} --query "INSERT INTO t2 VALUES (4), (5)"
${OPTIMIZE} --query "OPTIMIZE TABLE t2 MANIFEST SETTINGS iceberg_manifest_min_count_to_compact = 1" 2>&1
${CH} --query "ALTER TABLE t2 DELETE WHERE x = 1"
S_DELETE=$(metadata_field "${T2}" current-snapshot-id)
${OPTIMIZE} --query "OPTIMIZE TABLE t2" 2>&1
current_snapshot "${T2}" t2 "${S_DELETE}"
${CH} --query "SELECT arraySort(groupArray(x)) FROM t2"

echo '--- no position deletes'
VERSION_BEFORE=$(latest_version "${T2}")
${OPTIMIZE} --query "OPTIMIZE TABLE t2" 2>&1
echo "new versions: $(( $(latest_version "${T2}") - VERSION_BEFORE ))"

echo '--- null current-snapshot-id'
# The spec allows JSON null for "no current snapshot", and other writers emit it.
T5="${BASE}/t5"
${CH} --query "CREATE TABLE t5 (x Int64) ENGINE = IcebergLocal('${T5}/', 'Parquet')"
${CH} --query "INSERT INTO t5 VALUES (1), (2)"
${CH} --query "ALTER TABLE t5 DELETE WHERE x = 1"
python3 -c "import json, sys; p = sys.argv[1]; m = json.load(open(p)); m['current-snapshot-id'] = None; json.dump(m, open(p, 'w'))" "$(latest_metadata "${T5}")"
VERSION_BEFORE=$(latest_version "${T5}")
${OPTIMIZE} --query "OPTIMIZE TABLE t5" 2>&1
echo "new versions: $(( $(latest_version "${T5}") - VERSION_BEFORE ))"
${OPTIMIZE} --query "OPTIMIZE TABLE t5 MANIFEST SETTINGS iceberg_manifest_min_count_to_compact = 1" 2>&1
echo "new versions: $(( $(latest_version "${T5}") - VERSION_BEFORE ))"

echo '--- stale version hint'
T3="${BASE}/t3"
${CH} --query "CREATE TABLE t3 (x Int64) ENGINE = IcebergLocal('${T3}/', 'Parquet')"
${CH} --query "INSERT INTO t3 VALUES (1), (2)"
${CH} --query "ALTER TABLE t3 DELETE WHERE x = 1"
STALE_VERSION=$(latest_version "${T3}")
${CH} --query "INSERT INTO t3 VALUES (3)"
echo -n "${STALE_VERSION}" > "${T3}/metadata/version-hint.text"
${CH} --query "CREATE TABLE t3_hinted ENGINE = IcebergLocal('${T3}/', 'Parquet') SETTINGS iceberg_use_version_hint = 1"
${CH} --query "SELECT arraySort(groupArray(x)) FROM t3_hinted"
${OPTIMIZE} --query "OPTIMIZE TABLE t3_hinted" 2>&1
echo "hint names the latest version: $([[ "$(cat "${T3}/metadata/version-hint.text")" == "$(latest_version "${T3}")" ]] && echo 1 || echo 0)"
${CH} --query "SELECT arraySort(groupArray(x)) FROM t3_hinted"
${CH} --query "SELECT arraySort(groupArray(x)) FROM t3"

echo '--- schema evolution'
T4="${BASE}/t4"
${CH} --query "CREATE TABLE t4 (x Int32, s String) ENGINE = IcebergLocal('${T4}/', 'Parquet')"
${CH} --query "INSERT INTO t4 VALUES (1, 'a'), (2, 'b'), (3, 'c')"
${CH} --query "ALTER TABLE t4 RENAME COLUMN s TO t"
${CH} --query "ALTER TABLE t4 MODIFY COLUMN x Int64"
${CH} --query "ALTER TABLE t4 DELETE WHERE x = 1"
${OPTIMIZE} --query "OPTIMIZE TABLE t4" 2>&1
${CH} --query "SELECT x, t, toTypeName(x) FROM t4 ORDER BY x"

echo '--- expire_snapshots reclaims the replaced files'
${CH} --allow_experimental_expire_snapshots=1 --query "ALTER TABLE t4 EXECUTE expire_snapshots(retain_last = 1, retention_period = '1ms')" > /dev/null
echo "data files: $(ls "${T4}/data" | grep -c -v 'deletes'), delete files: $(ls "${T4}/data" | grep -c 'deletes')"
${CH} --query "SELECT x, t FROM t4 ORDER BY x"

echo '--- after a time-travel SELECT'
# https://github.com/ClickHouse/ClickHouse/issues/123282
T6="${BASE}/t6"
${CH} --query "CREATE TABLE t6 (id Int32) ENGINE = IcebergLocal('${T6}/', 'Parquet')"
${CH} --query "INSERT INTO t6 VALUES (1), (2)"
S_FIRST=$(metadata_field "${T6}" current-snapshot-id)
${CH} --query "ALTER TABLE t6 MODIFY COLUMN id Int64"
${CH} --query "INSERT INTO t6 VALUES (3000000000)"
${CH} --query "ALTER TABLE t6 DELETE WHERE id = 1"
${CH} --query "SELECT id, toTypeName(id) FROM t6 ORDER BY id SETTINGS iceberg_snapshot_id = ${S_FIRST}"
${OPTIMIZE} --query "OPTIMIZE TABLE t6" 2>&1
${CH} --query "SELECT id, toTypeName(id) FROM icebergLocal('${T6}/', 'Parquet') ORDER BY id"

echo '--- after DROP PARTITION'
# https://github.com/ClickHouse/ClickHouse/issues/123909
T7="${BASE}/t7"
${CH} --query "CREATE TABLE t7 (id Int64, p String) ENGINE = IcebergLocal('${T7}/', 'Parquet') PARTITION BY p"
${CH} --query "INSERT INTO t7 VALUES (1, 'a'), (2, 'a'), (3, 'b')"
${CH} --query "ALTER TABLE t7 DELETE WHERE id = 1"
${CH} --query "ALTER TABLE t7 DROP PARTITION 'b'"
${OPTIMIZE} --query "OPTIMIZE TABLE t7" 2>&1
live_files t7
${CH} --query "SELECT arraySort(groupArray(id)) FROM t7"

echo '--- sort order'
READ_IN_ORDER="max_threads = 1, optimize_read_in_order = 1, optimize_sorting_by_input_stream_properties = 1, enable_parallel_replicas = 0"
# Not the schema id: in `DBReplicated` the replica of the other shard applies each `ALTER` again, which adds a schema.
sort_order() { ${CH} --query "SELECT schema_id = $(metadata_field "$2" current-schema-id), sort_order_id FROM system.iceberg_files WHERE database = currentDatabase() AND table = '$1' AND content = 'DATA'"; }
T8="${BASE}/t8"
${CH} --query "CREATE TABLE t8 (k Int64) ENGINE = IcebergLocal('${T8}/', 'Parquet') ORDER BY k"
${CH} --query "INSERT INTO t8 SETTINGS max_threads = 1, max_insert_threads = 1 VALUES (2), (1), (3)"
${CH} --query "ALTER TABLE t8 DELETE WHERE k = 2"
${OPTIMIZE} --query "OPTIMIZE TABLE t8" 2>&1
sort_order t8 "${T8}"
# Sorted by `k` while `x` was an `int`, then sort order 1 set to `truncate[10](x)`: the rows are in Iceberg's 32-bit order of the
# `truncate`, which reading in order does not take for the order over `long` (see 05978), also after the file is rewritten.
T9="${BASE}/t9"
${CH} --query "CREATE TABLE t9 (k Int64, x Int32) ENGINE = IcebergLocal('${T9}/', 'Parquet') ORDER BY k"
${CH} --query "INSERT INTO t9 SETTINGS max_threads = 1, max_insert_threads = 1 VALUES (1, 0), (2, 5), (3, -2147483648), (4, -2147483647)"
${CH} --query "ALTER TABLE t9 MODIFY COLUMN x Nullable(Int64)"
python3 - "$(latest_metadata "${T9}")" <<'PY'
import json, sys
path = sys.argv[1]
with open(path) as f:
    metadata = json.load(f)
for order in metadata["sort-orders"]:
    if order["order-id"] == metadata["default-sort-order-id"]:
        order["fields"][0].update({"source-id": 2, "transform": "truncate[10]"})
with open(path, "w") as f:
    json.dump(metadata, f)
PY
${CH} --query "ALTER TABLE t9 DELETE WHERE k = 2"
${OPTIMIZE} --query "OPTIMIZE TABLE t9" 2>&1
sort_order t9 "${T9}"
${CH} --query "SELECT groupArray(icebergTruncate(10, x)) FROM (SELECT x FROM t9 ORDER BY icebergTruncate(10, x)) SETTINGS ${READ_IN_ORDER}"

echo '--- schema removed from the metadata'
# Java's expiry with `clean_expired_metadata` removes the schemas no retained snapshot uses, also the one of a live manifest.
T10="${BASE}/t10"
${CH} --query "CREATE TABLE t10 (x Int32, s String) ENGINE = IcebergLocal('${T10}/', 'Parquet')"
${CH} --query "INSERT INTO t10 VALUES (1, 'a'), (2, 'b'), (3, 'c')"
${CH} --query "ALTER TABLE t10 RENAME COLUMN s TO t"
${CH} --query "ALTER TABLE t10 DELETE WHERE x = 1"
${CH} --allow_experimental_expire_snapshots=1 --query "ALTER TABLE t10 EXECUTE expire_snapshots(retain_last = 1, retention_period = '1ms')" > /dev/null
python3 - "$(latest_metadata "${T10}")" <<'PY'
import json, sys
path = sys.argv[1]
with open(path) as f:
    metadata = json.load(f)
metadata["schemas"] = [s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"]]
with open(path, "w") as f:
    json.dump(metadata, f)
PY
${OPTIMIZE} --query "OPTIMIZE TABLE t10" 2>&1
live_files t10
${CH} --query "SELECT x, t FROM t10 ORDER BY x"

echo '--- negative record count'
# The fixture of 04615: the manifest entry of its only data file has `record_count` = -1. `INSERT` needs the absent `total-records`.
T11="${BASE}/t11"
cp -r "${CUR_DIR}/data_minio/iceberg_negative_record_count_test" "${T11}"
sed -i 's/"total-data-files"/"total-records": "1", "total-data-files"/' "$(latest_metadata "${T11}")"
${CH} --query "CREATE TABLE t11 ENGINE = IcebergLocal('${T11}/', 'Parquet')"
${CH} --query "INSERT INTO t11 (order_number) VALUES (100), (101)"
${CH} --query "ALTER TABLE t11 DELETE WHERE order_number = 100"
VERSION_BEFORE=$(latest_version "${T11}")
ERR=$(${OPTIMIZE} --query "OPTIMIZE TABLE t11" 2>&1)
grep -oF 'has a negative record count' <<< "${ERR}" | head -n1
echo "new versions: $(( $(latest_version "${T11}") - VERSION_BEFORE ))"

echo '--- type change that is not a promotion'
# Iceberg allows neither `long` -> `int` nor optional -> required, and `date` -> `timestamp` only since format version 3.
# The current schema gets the change in column `c`.
change_column() {
    python3 - "$(latest_metadata "$1")" "$2" "$3" <<'PY'
import copy, json, sys
path, keys, value = sys.argv[1:]
with open(path) as f:
    metadata = json.load(f)
schema = copy.deepcopy(metadata["schemas"][-1])
schema["schema-id"] += 1
holder = schema["fields"][1]
*parents, key = keys.split("/")
for parent in parents:
    holder = holder[int(parent) if parent.isdigit() else parent]
holder[key] = json.loads(value)
metadata["schemas"].append(schema)
metadata["current-schema-id"] = schema["schema-id"]
with open(path, "w") as f:
    json.dump(metadata, f)
PY
}
refused_optimize() {
    local files_before err
    files_before=$(list_files "$2")
    err=$(${OPTIMIZE} --query "OPTIMIZE TABLE $1" 2>&1)
    grep -oF ICEBERG_SPECIFICATION_VIOLATION <<< "${err}" | head -n1
    echo "files unchanged: $([[ "$(list_files "$2")" == "${files_before}" ]] && echo 1 || echo 0)"
}
T12="${BASE}/t12"
${CH} --query "CREATE TABLE t12 (id Int32, c Int64) ENGINE = IcebergLocal('${T12}/', 'Parquet')"
${CH} --query "INSERT INTO t12 VALUES (1, 5000000000), (2, 6)"
${CH} --query "ALTER TABLE t12 DELETE WHERE id = 2"
change_column "${T12}" type '"int"'
refused_optimize t12 "${T12}"
T13="${BASE}/t13"
${CH} --query "CREATE TABLE t13 (id Int32, c Nullable(Int64)) ENGINE = IcebergLocal('${T13}/', 'Parquet')"
${CH} --query "INSERT INTO t13 VALUES (1, NULL), (2, 6)"
${CH} --query "ALTER TABLE t13 DELETE WHERE id = 2"
change_column "${T13}" required true
refused_optimize t13 "${T13}"
T14="${BASE}/t14"
${CH} --query "CREATE TABLE t14 (id Int32, c Date32) ENGINE = IcebergLocal('${T14}/', 'Parquet') SETTINGS iceberg_format_version = 2"
${CH} --query "INSERT INTO t14 VALUES (1, '2024-06-15'), (2, '2024-06-16')"
${CH} --query "ALTER TABLE t14 DELETE WHERE id = 2"
change_column "${T14}" type '"timestamp"'
refused_optimize t14 "${T14}"
T15="${BASE}/t15"
${CH} --query "CREATE TABLE t15 (id Int32, c Tuple(d Date32)) ENGINE = IcebergLocal('${T15}/', 'Parquet') SETTINGS iceberg_format_version = 2"
${CH} --query "INSERT INTO t15 VALUES (1, tuple('2024-06-15')), (2, tuple('2024-06-16'))"
${CH} --query "ALTER TABLE t15 DELETE WHERE id = 2"
change_column "${T15}" type/fields/0/type '"timestamp"'
refused_optimize t15 "${T15}"

echo '--- equality deletes are refused'
# The shared read-only fixture of 04613 (position and equality deletes; ClickHouse cannot write the latter).
# Parallel replicas cannot read deletes, so they are off for this table.
EQ="${CH} --enable_parallel_replicas=0"
${EQ} --query "CREATE TABLE t_eq ENGINE = IcebergS3(s3_conn, filename = 'deletes_db/eq_deletes_table')"
eq_history() { ${EQ} --query "SELECT count() FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't_eq'"; }
HISTORY_BEFORE=$(eq_history)
ERR=$(${OPTIMIZE} --enable_parallel_replicas=0 --query "OPTIMIZE TABLE t_eq" 2>&1)
grep -oF NOT_IMPLEMENTED <<< "${ERR}" | head -n1
grep -oF 'does not support equality deletes' <<< "${ERR}" | head -n1
echo "history unchanged: $([[ "$(eq_history)" == "${HISTORY_BEFORE}" ]] && echo 1 || echo 0)"
${EQ} --query "SELECT count() FROM t_eq"
${EQ} --query "DROP TABLE t_eq"

${CH} --query "DROP TABLE t1_by_uuid"
${CH} --query "DROP TABLE t3_hinted"
for t in t1 t2 t3 t4 t5 t6 t7 t8 t9 t10 t11 t12 t13 t14 t15; do ${CH} --query "DROP TABLE ${t}"; done
rm -rf "${BASE}"
