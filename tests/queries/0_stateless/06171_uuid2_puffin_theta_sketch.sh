#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: DataSketches is not built in fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A Theta sketch of `UUID2` values hashes the same canonical bytes as of `UUID` values with the same identifiers.

OUT="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$OUT"

$CLICKHOUSE_LOCAL -q "
INSERT INTO FUNCTION file('$OUT/sketch.puffin', Puffin) SETTINGS output_format_puffin_blob_type = 'apache-datasketches-theta-v1', output_format_puffin_field_ids = '1,2', output_format_puffin_snapshot_id = 1, output_format_puffin_sequence_number = 1
SELECT
    toUUID(['00112233-4455-6677-8899-aabbccddeeff', 'f0e1d2c3-b4a5-9687-7869-5a4b3c2d1e0f'][number + 1]) AS u1,
    toUUID2(['00112233-4455-6677-8899-aabbccddeeff', 'f0e1d2c3-b4a5-9687-7869-5a4b3c2d1e0f'][number + 1]) AS u2
FROM numbers(2)
"

$CLICKHOUSE_LOCAL -q "
SELECT
    count(),
    uniqExact(hex(substring(blob, (reinterpretAsUInt8(substring(blob, 1, 1)) % 64) * 8 + 1))),
    groupArray(m.properties['ndv'])
FROM file('$OUT/sketch.puffin', PuffinMetadata) AS m, file('$OUT/sketch.puffin', RawBLOB, 'raw String') AS r
ARRAY JOIN [substring(r.raw, m.offset + 1, m.length)] AS blob
"

rm -rf "${OUT:?}"
