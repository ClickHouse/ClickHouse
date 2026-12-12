#!/usr/bin/env bash
# Regression for metadata of a parameterized view written before `use_declared_schema_for_parameterized_views`:
# such a definition keeps the user-written column list but ignores it. After an upgrade (or a `RESTORE`) it
# must still behave as before - the list is neither exposed nor enforced - whatever the setting value is,
# because only a definition carrying the `ENFORCED` marker declares an enforced schema.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}_data"
rm -rf "$DATA_DIR" "${DATA_DIR}.v.sql.orig"

# A view created by a server that ignores the list: the stored definition has no column list at all.
$CLICKHOUSE_LOCAL --path="$DATA_DIR" --multiquery -q "
    CREATE DATABASE legacy ENGINE = Atomic;
    CREATE VIEW legacy.v AS SELECT toUInt64({p:UInt64}) AS n;"

# Rewrite the stored definition into the pre-feature shape: a column list that disagrees with the real output.
METADATA_FILE=$(find -L "$DATA_DIR/metadata/legacy" -name 'v.sql')
sed -i -E "s/(ATTACH VIEW [^ ]+ UUID '[^']+')/\1 (n UInt64, s String)/" "$METADATA_FILE"
grep -c 's String' "$METADATA_FILE"
cp "$METADATA_FILE" "${DATA_DIR}.v.sql.orig"

for value in 0 1
do
    echo "-- setting = $value: the view is callable and the list is not exposed"
    $CLICKHOUSE_LOCAL --path="$DATA_DIR" --multiquery -q "
        SET use_declared_schema_for_parameterized_views = $value;
        SELECT * FROM legacy.v(p = 3);
        SELECT count() FROM system.columns WHERE database = 'legacy' AND table = 'v';
        SHOW COLUMNS FROM legacy.v;"
done

echo '-- the stored definition is left untouched and carries no marker'
cmp "$METADATA_FILE" "${DATA_DIR}.v.sql.orig" && echo unchanged
grep -c 'ENFORCED' "$METADATA_FILE"

rm -rf "$DATA_DIR" "${DATA_DIR}.v.sql.orig"
