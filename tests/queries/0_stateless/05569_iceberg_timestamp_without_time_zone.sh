#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
#
# An Iceberg `timestamp` (without time zone) holds a wall-clock value: it must be shown as stored and
# compared with literals the same way in any session time zone, for tables written by Spark and by
# ClickHouse, with and without pruning. https://github.com/ClickHouse/ClickHouse/issues/130025
#
# Every statement pins `session_timezone`, because the test runner randomizes that setting.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ts_ntz` is a Spark `TIMESTAMP_NTZ` (Iceberg `timestamp`) column, row `id` holds `id * 3600000001` microseconds:
# Spark reads row 7 back as `1970-01-01 07:00:00.000007`. `icebergLocal` in `clickhouse-local` only reads
# paths inside the current directory.
echo "--- table written by Spark, Asia/Shanghai session ---"
cd "$CUR_DIR/data_lake_corpus" || exit 1
$CLICKHOUSE_LOCAL --session_timezone Asia/Shanghai -q "
    SELECT toTypeName(ts_ntz) FROM icebergLocal('iceberg/v2_all_types') LIMIT 1;
    SELECT ts_ntz FROM icebergLocal('iceberg/v2_all_types') WHERE id = 7;
    SELECT count() FROM icebergLocal('iceberg/v2_all_types') WHERE ts_ntz = '1970-01-01 07:00:00.000007'
        SETTINGS use_iceberg_partition_pruning = 1;
    SELECT count() FROM icebergLocal('iceberg/v2_all_types') WHERE ts_ntz = '1970-01-01 07:00:00.000007'
        SETTINGS use_iceberg_partition_pruning = 0;
    SELECT count() FROM icebergLocal('iceberg/v2_all_types') WHERE ts_ntz < '1970-01-01 08:00:00'
        SETTINGS use_iceberg_partition_pruning = 1;
    SELECT count() FROM icebergLocal('iceberg/v2_all_types') WHERE ts_ntz < '1970-01-01 08:00:00'
        SETTINGS use_iceberg_partition_pruning = 0;
"

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}_ts"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
EVOLVED_PATH="${USER_FILES_PATH}/${TABLE}_evolved/"
DROPPED_PATH="${USER_FILES_PATH}/${TABLE}_dropped/"

trap 'rm -rf "${TABLE_PATH}" "${EVOLVED_PATH}" "${DROPPED_PATH}" 2>/dev/null' EXIT

# Identity partitioning puts the timestamp into every manifest as a partition field, and the two INSERTs
# write two data files. Background Iceberg compaction would rewrite the manifests, so it is pinned off.
${CLICKHOUSE_CLIENT} --session_timezone UTC --query "
    CREATE TABLE ${TABLE} (ts DateTime64(6), id Int32)
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet') PARTITION BY (ts)
    SETTINGS allow_experimental_iceberg_compaction = 0;
"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "
    INSERT INTO ${TABLE} SETTINGS session_timezone = 'Asia/Shanghai' VALUES ('2024-06-11 12:34:56.123456', 1);
    INSERT INTO ${TABLE} SETTINGS session_timezone = 'UTC' VALUES ('2024-06-12 01:00:00', 2);
"

echo "--- table written by ClickHouse, rows as inserted ---"
${CLICKHOUSE_CLIENT} --query "
    SELECT ts, id FROM ${TABLE} ORDER BY id SETTINGS session_timezone = 'UTC' FORMAT TSV"

echo "--- table written by ClickHouse, Asia/Shanghai session ---"
${CLICKHOUSE_CLIENT} --query "
    SELECT ts FROM ${TABLE} WHERE id = 1 SETTINGS session_timezone = 'Asia/Shanghai';
    SELECT count() FROM ${TABLE} WHERE ts = '2024-06-11 12:34:56.123456'
        SETTINGS session_timezone = 'Asia/Shanghai', use_iceberg_partition_pruning = 1;
    SELECT count() FROM ${TABLE} WHERE ts = '2024-06-11 12:34:56.123456'
        SETTINGS session_timezone = 'Asia/Shanghai', use_iceberg_partition_pruning = 0;
    SELECT count() FROM icebergLocal('${TABLE_PATH}') WHERE ts = '2024-06-11 12:34:56.123456'
        SETTINGS session_timezone = 'Asia/Shanghai', use_iceberg_partition_pruning = 1;
    SELECT count() FROM icebergLocal('${TABLE_PATH}') WHERE ts = '2024-06-11 12:34:56.123456'
        SETTINGS session_timezone = 'Asia/Shanghai', use_iceberg_partition_pruning = 0;"

# The Avro type of a `timestamp` partition field in a manifest is `timestamp-micros` with
# `adjust-to-utc: false`; `true` would declare it a `timestamptz`.
echo "--- manifest partition field type ---"
grep -aho '"adjust-to-utc":[a-z]*' "${TABLE_PATH}metadata/"*.avro | sort -u

# Iceberg v3 lets an `unknown` field become any type. The flag follows the field's type in the current
# schema, `timestamptz` here, not the `unknown` of the older one.
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${TABLE}_evolved (ts Nullable(DateTime64(6)), id Int32)
    ENGINE = IcebergLocal('${EVOLVED_PATH}', 'Parquet') PARTITION BY (ts)
    SETTINGS iceberg_format_version = 3, allow_experimental_iceberg_compaction = 0;
"
python3 - "${EVOLVED_PATH}metadata" <<'PY'
import json, os, re, sys

metadata_dir = sys.argv[1]
latest = max((f for f in os.listdir(metadata_dir) if re.match(r"v\d+\.metadata\.json$", f)), key=lambda f: int(f[1:].split(".")[0]))
with open(os.path.join(metadata_dir, latest)) as fh:
    metadata = json.load(fh)

older = metadata["schemas"][0]
current = json.loads(json.dumps(older))
current["schema-id"] = older["schema-id"] + 1
for schema, ts_type in ((older, "unknown"), (current, "timestamptz")):
    for field in schema["fields"]:
        if field["name"] == "ts":
            field["type"] = ts_type
metadata["schemas"] = [older, current]
metadata["current-schema-id"] = current["schema-id"]

version = int(latest[1:].split(".")[0]) + 1
with open(os.path.join(metadata_dir, f"v{version}.metadata.json"), "w") as fh:
    json.dump(metadata, fh)
PY
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "
    INSERT INTO ${TABLE}_evolved SETTINGS session_timezone = 'UTC' VALUES ('2024-06-11 12:34:56.123456', 1);"

echo "--- manifest partition field type, timestamptz promoted from unknown ---"
grep -aho '"adjust-to-utc":[a-z]*' "${EVOLVED_PATH}metadata/"*.avro | sort -u

# A data file of an older partition spec can have a schema without the source column of that spec. The flag of a new
# manifest for such files still follows the type of that column, `timestamptz` here.
for version in 2 3; do
    path="${DROPPED_PATH}v${version}/"
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "
        CREATE TABLE ${TABLE}_dropped (ts Nullable(DateTime64(6)), id Int32)
        ENGINE = IcebergLocal('${path}', 'Parquet') PARTITION BY (ts) SETTINGS iceberg_format_version = ${version};
        INSERT INTO ${TABLE}_dropped VALUES ('2024-06-11 12:34:56.123456', 1);
        INSERT INTO ${TABLE}_dropped VALUES ('2024-06-12 01:00:00', 2);
        DROP TABLE ${TABLE}_dropped SYNC;
    "
    python3 - "${path}metadata" <<'PY'
import copy, json, os, re, sys

metadata_dir = sys.argv[1]
version = max(int(m.group(1)) for m in (re.match(r"v(\d+)\.metadata\.json$", f) for f in os.listdir(metadata_dir)) if m)
with open(os.path.join(metadata_dir, f"v{version}.metadata.json")) as fh:
    metadata = json.load(fh)

older = metadata["schemas"][0]
for field in older["fields"]:
    if field["name"] == "ts":
        field["type"] = "timestamptz"
current = copy.deepcopy(older)
current["schema-id"] = older["schema-id"] + 1
current["fields"] = [field for field in current["fields"] if field["name"] != "ts"]
metadata["schemas"] = [older, current]
metadata["current-schema-id"] = current["schema-id"]
for snapshot in metadata["snapshots"]:
    snapshot["schema-id"] = current["schema-id"]
metadata["default-spec-id"] += 1
metadata["partition-specs"].append({"spec-id": metadata["default-spec-id"], "fields": []})

with open(os.path.join(metadata_dir, f"v{version + 1}.metadata.json"), "w") as fh:
    json.dump(metadata, fh)
PY
    touch "${path}old_manifests"
    # `OPTIMIZE ... MANIFEST` does not support format version 3, and only format version 3 has deletion vectors.
    if [ "${version}" = 2 ]; then
        echo "--- rewritten manifest partition field type, timestamptz source column dropped ---"
        query="OPTIMIZE TABLE ${TABLE}_dropped MANIFEST"
    else
        echo "--- deletion vector manifest partition field type, timestamptz source column dropped ---"
        query="ALTER TABLE ${TABLE}_dropped DELETE WHERE id = 1"
    fi
    ${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_compaction=1 \
        --iceberg_manifest_min_count_to_compact=1 --iceberg_insert_single_manifest_for_all_partitions=1 --query "
        CREATE TABLE ${TABLE}_dropped ENGINE = IcebergLocal('${path}', 'Parquet');
        ${query};
        DROP TABLE ${TABLE}_dropped SYNC;"
    find "${path}metadata" -name '*.avro' -newer "${path}old_manifests" -exec grep -aho '"adjust-to-utc":[a-z]*' {} + | sort -u
done

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE} SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}_evolved SYNC"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}_dropped SYNC"
