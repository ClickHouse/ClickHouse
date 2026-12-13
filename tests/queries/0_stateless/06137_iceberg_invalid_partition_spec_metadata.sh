#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg is not in fast test

# A partition spec gets field ids by position only when none of its fields has one. A format version 1 manifest without
# `partition-spec-id` is read with its own `partition-spec`, which has to be one of the partition specs of the table.
# The metadata files of `data_iceberg/duckdb/data/persistent/iceberg_v1_deprecated/default/legacy_v1` are from
# duckdb/duckdb-iceberg at b57f45c2c789 (MIT License).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$WORK"
mkdir -p "$WORK"
trap 'rm -rf "$WORK"' EXIT

# The table `location` is relative, so the table is addressed relative to the directory that contains `data`.
LEGACY='data/persistent/iceberg_v1_deprecated/default/legacy_v1'
SRC="$CUR_DIR/data_iceberg/duckdb"

# Runs `SELECT <columns> FROM <the table read with metadata/<metadata file>> <rest>` in <directory>. Prints the rows, or the
# error code name of the first exception with what its message names: the invalid field and the missing key.
read_table()
{
    local out
    if out=$(cd "$1" && $CLICKHOUSE_LOCAL --session_timezone UTC -q "SELECT $3 FROM icebergLocal('$LEGACY', SETTINGS iceberg_metadata_file_path = 'metadata/$2') $4" < /dev/null 2>&1); then
        echo "$out"
    else
        local message code names
        message=$(grep -m1 -E '^Code: [0-9]+\.' <<<"$out")
        code=$(grep -oE '\([A-Z_]+\)$' <<<"$message" | tr -d '()')
        names=$(grep -oE "invalid field '[^']+'|no '[a-z-]+'" <<<"$message" | paste -sd ' ')
        echo "$code $names"
    fi
}

# `v2.metadata.json` with `partition-specs`, whose only spec gives a field id to the first of its two fields.
mkdir -p "$WORK/$LEGACY/metadata"
cp -r "$SRC/$LEGACY/data" "$WORK/$LEGACY/"
cp "$SRC/$LEGACY/metadata/d65f86b0-b799-467f-b1f4-9c697e4c4fc7-m0.avro" "$WORK/$LEGACY/metadata/"
python3 - "$SRC/$LEGACY/metadata/v2.metadata.json" "$WORK/$LEGACY/metadata/partial-ids-in-specs.metadata.json" <<'EOF'
import json, sys
m = json.load(open(sys.argv[1]))
m["default-spec-id"] = 0
m["partition-specs"] = [{"spec-id": 0, "fields": m["partition-spec"] + [{"name": "id_bucket", "transform": "bucket[4]", "source-id": 1}]}]
json.dump(m, open(sys.argv[2], "w"), indent=4)
EOF

# The same with two specs: the default spec 0 is valid, the second one gives a field id to the first of its two fields only.
python3 - "$SRC/$LEGACY/metadata/v2.metadata.json" "$WORK/$LEGACY/metadata/partial-ids-in-second-spec.metadata.json" <<'EOF'
import json, sys
m = json.load(open(sys.argv[1]))
m["default-spec-id"] = 0
m["partition-specs"] = [
    {"spec-id": 0, "fields": m["partition-spec"]},
    {"spec-id": 1, "fields": m["partition-spec"] + [{"name": "id_bucket", "transform": "bucket[4]", "source-id": 1}]},
]
json.dump(m, open(sys.argv[2], "w"), indent=4)
EOF

# Copies of a metadata file of a table with one partition spec, now with two: the original one is the second entry and not
# the default, and `partition-spec` is the default one, as in a v1 metadata.
two_partition_specs()
{
    cp "$SRC/$LEGACY/metadata/$1-m0.avro" "$WORK/$LEGACY/metadata/"
    python3 - "$SRC/$LEGACY/metadata/$1.metadata.json" "$WORK/$LEGACY/metadata/$2" <<'EOF'
import json, sys
m = json.load(open(sys.argv[1]))
spec1 = [{"name": "id_bucket", "transform": "bucket[4]", "source-id": 1, "field-id": 1001}]
m["partition-specs"] = [{"spec-id": 1, "fields": spec1}, {"spec-id": 0, "fields": m["partition-spec"]}]
m["partition-spec"] = spec1
m["default-spec-id"] = 1
m["last-partition-id"] = 1001
json.dump(m, open(sys.argv[2], "w"), indent=4)
EOF
}
two_partition_specs no-optional-manifest-keys manifest-spec-not-default.metadata.json
two_partition_specs no-matching-partition-spec manifest-spec-none-of-two.metadata.json

echo '--- no partition field has a field id'
read_table "$SRC" no-partition-field-ids.metadata.json '*' 'ORDER BY id'
echo '--- no field of a spec of partition-specs has a field id'
read_table "$SRC" no-partition-field-ids-in-specs.metadata.json '*' 'ORDER BY id'
echo '--- only some fields of partition-spec have a field id'
read_table "$SRC" some-partition-field-ids.metadata.json '*' 'ORDER BY id'
read_table "$SRC" some-partition-field-ids.metadata.json 'count()'
echo '--- only some fields of a spec of partition-specs have a field id'
read_table "$WORK" partial-ids-in-specs.metadata.json '*' 'ORDER BY id'
read_table "$WORK" partial-ids-in-specs.metadata.json 'count()'
echo '--- only some fields of a spec of partition-specs that is not the first or default one have a field id'
read_table "$WORK" partial-ids-in-second-spec.metadata.json '*' 'ORDER BY id'
echo '--- manifest without partition-spec-id with a partition spec of the table'
read_table "$SRC" no-optional-manifest-keys.metadata.json '*' 'ORDER BY id'
echo '--- manifest without partition-spec-id with a partition spec of the table that is not the first or default one'
read_table "$WORK" manifest-spec-not-default.metadata.json '*' 'ORDER BY id'
echo '--- manifest without partition-spec-id with a partition spec that the table does not have'
read_table "$SRC" no-matching-partition-spec.metadata.json '*' 'ORDER BY id'
read_table "$SRC" no-matching-partition-spec.metadata.json 'count()'
echo '--- manifest without partition-spec-id with none of the two partition specs of the table'
read_table "$WORK" manifest-spec-none-of-two.metadata.json '*' 'ORDER BY id'
