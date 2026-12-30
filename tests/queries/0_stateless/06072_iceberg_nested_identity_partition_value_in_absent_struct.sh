#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg (Avro) is not in fast test

# A data file does not store a struct, and the manifest has identity partition values for fields of the struct.
# A non-NULL value makes the struct present in the rows of the file, so its other fields have their own `initial-default`
# (https://iceberg.apache.org/spec/#column-projection), also the fields of a struct in it that has a partition value too.
# If all the values are NULL, the struct is NULL, as it is without partition values.
# The table is `data/persistent/partition_values_missing_edge_cases/default/mixed` of `data_iceberg/duckdb`,
# with the identity partition fields `region`, `address.country` and `address.geo.code`. Its data files:
#   4: `address` without `country` and `geo.code`, the partition values are NULL;  5: all the fields;
#   7: no `address`;  8: `address` with `city` only;  9: as 4, but without identity partition fields;
#   11: no `address`, the partition values are NULL.
# The row 10 is left out: its data file has no field ids.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The table location is relative, so the queries run from the directory that has this path.
TABLE=data/persistent/partition_values_missing_edge_cases/default/mixed
MIXED="icebergLocal('$TABLE', SETTINGS iceberg_metadata_file_path = 'metadata/final.metadata.json')"
IDS="id IN (4, 5, 7, 8, 9, 11)"

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DIR"
trap 'rm -rf "$DIR"' EXIT

# Copies the table to the directory $1 and adds fields to the struct `address`: `zip` without a default, the struct
# `contact` without a default (its field has one), the struct `tags` with a default.
# With $2 = `struct_default`, the struct `address` has a default as well.
make_table()
{
    mkdir -p "$DIR/$1/$(dirname "$TABLE")"
    cp -r "$CUR_DIR/data_iceberg/duckdb/$TABLE" "$DIR/$1/$(dirname "$TABLE")/"
    python3 - "$DIR/$1/$TABLE/metadata/final.metadata.json" "$2" <<'EOF'
import json, sys
with open(sys.argv[1]) as f:
    metadata = json.load(f)
[schema] = metadata["schemas"]
address = schema["fields"][2]
assert address["name"] == "address" and [field["name"] for field in address["type"]["fields"]] == ["country", "city", "geo"]
address["type"]["fields"] += [
    {"id": 10, "name": "zip", "required": False, "type": "string"},
    {"id": 11, "name": "contact", "required": False, "type": {"type": "struct", "fields": [
        {"id": 12, "name": "phone", "required": False, "type": "string", "initial-default": "no-phone"}]}},
    {"id": 13, "name": "tags", "required": False, "initial-default": {}, "type": {"type": "struct", "fields": [
        {"id": 14, "name": "kind", "required": False, "type": "string", "initial-default": "plain"},
        {"id": 15, "name": "note", "required": False, "type": "string"}]}},
]
if sys.argv[2] == "struct_default":
    address["initial-default"] = {}
metadata["last-column-id"] = 15
with open(sys.argv[1], "w") as f:
    json.dump(metadata, f)
EOF
}

# $1 is the directory that has the table, $2 is the title, $3 are more columns to read.
read_table()
{
    cd "$1" || exit 1
    $CLICKHOUSE_LOCAL -q "
        SELECT '$2';
        SELECT id, region, address FROM $MIXED WHERE $IDS ORDER BY id;
        SELECT id, address.city, address.geo.label, address.geo $3 FROM $MIXED WHERE id IN (7, 8, 11) ORDER BY id;
        SELECT count(), sum(id) FROM $MIXED WHERE address.city = 'unknown-city' AND $IDS SETTINGS optimize_move_to_prewhere = 1;
        SELECT count(), sum(id) FROM $MIXED WHERE address.city = 'unknown-city' AND $IDS SETTINGS optimize_move_to_prewhere = 0;
        SELECT count(), sum(id) FROM $MIXED WHERE address.geo.label = 'unknown-label' AND $IDS SETTINGS optimize_move_to_prewhere = 1;
        SELECT count(), sum(id) FROM $MIXED WHERE address.geo.label = 'unknown-label' AND $IDS SETTINGS optimize_move_to_prewhere = 0;
    "
}

read_table "$CUR_DIR/data_iceberg/duckdb" 'the table as it is'
# The filter is evaluated in the reader: it sees the same struct.
$CLICKHOUSE_LOCAL -q "SELECT id FROM $MIXED PREWHERE address = ('fr', 'unknown-city', (84, 'unknown-label'))"

MORE=", address.zip, address.contact, address.contact.phone, address.tags, address.tags.kind"
make_table more_fields no_struct_default
read_table "$DIR/more_fields" 'more fields in the struct' "$MORE"

make_table struct_default struct_default
read_table "$DIR/struct_default" 'the struct has a default' "$MORE"
