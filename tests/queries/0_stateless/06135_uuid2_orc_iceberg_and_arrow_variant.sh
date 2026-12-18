#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: ORC is not built in fasttest.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA="$CUR_DIR/data_orc"
FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.arrow"
trap 'rm -f "$FILE"' EXIT

# An Iceberg `uuid` column of ORC (`binary` with `iceberg.binary-type=UUID`) is read as `UUID2` from the same bytes as `UUID`.
$CLICKHOUSE_LOCAL -q "
    SELECT 'orc';
    SELECT count(), count(uuid_col) FROM file('$DATA/iceberg_uuid.orc', ORC, 'id Nullable(Int32), uuid_col Nullable(UUID2), name Nullable(String)');
    SELECT id, uuid_col, toTypeName(uuid_col) FROM file('$DATA/iceberg_uuid.orc', ORC, 'id Int32, uuid_col UUID2, name String') ORDER BY uuid_col, id;
    SELECT id, l FROM file('$DATA/iceberg_uuid_nested.orc', ORC, 'id Int32, l Array(Nullable(UUID2))') ORDER BY id;
    SELECT id, v, variantType(v) FROM file('$DATA/iceberg_uuid_nested.orc', ORC, 'id Int32, v Variant(String, UUID2)') ORDER BY id;
"

# A `UUID` alternative of an Arrow union is read as a requested `UUID2` alternative and back.
$CLICKHOUSE_LOCAL -q "
    SELECT CAST(toUUID('00112233-4455-6677-8899-aabbccddeeff') AS Variant(UUID, String)) AS v
    INTO OUTFILE '$FILE' TRUNCATE FORMAT Arrow"
echo 'arrow'
$CLICKHOUSE_LOCAL -q "SELECT v, variantType(v) FROM file('$FILE', Arrow, 'v Variant(UUID2, String)')"
$CLICKHOUSE_LOCAL -q "
    SELECT CAST(toUUID2('00112233-4455-6677-8899-aabbccddeeff') AS Variant(UUID2, String)) AS v
    INTO OUTFILE '$FILE' TRUNCATE FORMAT Arrow"
$CLICKHOUSE_LOCAL -q "SELECT v, variantType(v) FROM file('$FILE', Arrow, 'v Variant(UUID, String)')"
