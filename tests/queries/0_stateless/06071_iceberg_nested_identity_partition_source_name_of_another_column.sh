#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg (Avro) is not in fast test

# The dot-joined name of an identity partition source nested in a struct (`address.country`) is also the name of
# a top-level column. The data file stores neither of the two fields. The field of the struct gets the partition value
# and the column gets its own value: its `initial-default`, or NULL if only the field of the struct has a default.
# The table is `nested_source` of `data_iceberg/duckdb` (see `05577_iceberg_nested_identity_partition_source_missing_from_file`)
# with the column added to the schema in its metadata file: Iceberg libraries refuse to create such a schema.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The table location is relative, so the queries run from the directory that has this path.
TABLE=data/persistent/partition_values_missing_from_files/warehouse/default/nested_source

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DIR"
trap 'rm -rf "$DIR"' EXIT

# Copies the table to the directory $1 and adds the column `address.country` to its schema.
# The field named by $2 has an `initial-default`: `column` (the new column) or `source` (the partition source).
make_table()
{
    mkdir -p "$DIR/$1/$(dirname "$TABLE")"
    cp -r "$CUR_DIR/data_iceberg/duckdb/$TABLE" "$DIR/$1/$(dirname "$TABLE")/"
    python3 - "$DIR/$1/$TABLE/metadata" "$2" <<'EOF'
import glob, json, os, sys
[path] = glob.glob(os.path.join(sys.argv[1], "00001-*.metadata.json"))
with open(path) as f:
    metadata = json.load(f)
[schema] = metadata["schemas"]
source = schema["fields"][1]["type"]["fields"][0]
assert source["name"] == "country" and source["id"] == 3
column = {"id": 5, "name": "address.country", "required": False, "type": "string"}
if sys.argv[2] == "column":
    column["initial-default"] = "column-default"
else:
    source["initial-default"] = "source-default"
schema["fields"].append(column)
metadata["last-column-id"] = 5
with open(path, "w") as f:
    json.dump(metadata, f)
EOF
}

for field_with_default in column source; do
    make_table "$field_with_default" "$field_with_default"
    cd "$DIR/$field_with_default" || exit 1
    $CLICKHOUSE_LOCAL -q "
        SELECT 'initial-default of the $field_with_default';
        SELECT id, address, \`address.country\` FROM icebergLocal('$TABLE') ORDER BY id;
        SELECT id, \`address.country\` FROM icebergLocal('$TABLE') ORDER BY id;
        SELECT count() FROM icebergLocal('$TABLE') PREWHERE \`address.country\` = 'column-default';
        -- The condition is evaluated after the reader, not as PREWHERE.
        SELECT count() FROM icebergLocal('$TABLE') WHERE \`address.country\` = 'column-default' SETTINGS optimize_move_to_prewhere = 0;
        SELECT count() FROM icebergLocal('$TABLE') WHERE \`address.country\` IS NULL;
        SELECT id FROM icebergLocal('$TABLE') PREWHERE address = ('fr', 'lyon');
    "
done
