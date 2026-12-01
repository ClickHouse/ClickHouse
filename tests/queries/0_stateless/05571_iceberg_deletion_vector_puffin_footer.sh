#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg is not in fast test

# A deletion vector applies to the data file that the Puffin footer names as the `referenced-data-file` of its blob
# (https://github.com/ClickHouse/ClickHouse/issues/129996). Tables, copied without modification:
# - data_iceberg/sirius: https://github.com/sirius-db/sirius/tree/eb9c3a132d3dcd00d8a480852534f3a3b8cf490c/test/cpp/integration/data (Apache License 2.0)
# - data_iceberg/duckdb: https://github.com/duckdb/duckdb-iceberg/tree/b57f45c2c78965c71f699aa23ae73c292923668e/data/persistent (MIT License, Copyright 2018-2025 Stichting DuckDB Foundation)
# - data_iceberg/tileverse: https://github.com/tileverse-io/parquetry/tree/fba9d4db27f93fd7e21f2dd121bd81f40646347e/internal/parquetry-testkit/src/main/resources (Apache License 2.0)
# The tables in data_iceberg/dv_puffin_footer are made from the Sirius tables by data_iceberg/dv_puffin_footer/generate.py.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function expect_violation()
{
    $CLICKHOUSE_LOCAL -q "$1" 2>&1 | grep -o -m1 'ICEBERG_SPECIFICATION_VIOLATION'
}

cd "$CUR_DIR/data_iceberg/sirius" || exit 1
T="test/cpp/integration/data"

# The manifest entries of the two deletion vectors carry each other's `content_offset`.
echo 'iceberg_v3_dv_misbound'
expect_violation "SELECT fruit, count FROM icebergLocal('$T/iceberg_v3_dv_misbound') ORDER BY ALL"
expect_violation "SELECT count() FROM icebergLocal('$T/iceberg_v3_dv_misbound')"
$CLICKHOUSE_LOCAL -q "SELECT * FROM icebergLocal('$T/iceberg_v3_dv_misbound')" 2>&1 | grep -c "referenced-data-file. is '$T/iceberg_v3_dv_misbound/data/0000[01]-"

echo 'iceberg_v3_deletion_vector'
$CLICKHOUSE_LOCAL -q "SELECT fruit, count FROM icebergLocal('$T/iceberg_v3_deletion_vector') ORDER BY ALL"

# A deletion vector written by old DuckDB versions is a whole file without a Puffin footer.
cd "$CUR_DIR/data_iceberg/duckdb" || exit 1
echo 'legacy_bare_deletion_vector'
$CLICKHOUSE_LOCAL -q "SELECT id, source FROM icebergLocal('data/persistent/legacy_bare_deletion_vector/warehouse/default/legacy_bare_deletion_vector') ORDER BY id"

# The test kit rewrote the paths in the metadata but not in the Puffin footer, which keeps the path the data file was
# written at.
cd "$CUR_DIR/data_iceberg/tileverse" || exit 1
echo 'deletion-vectors'
expect_violation "SELECT count(), sum(id) FROM icebergLocal('iceberg-deletes/deletion-vectors')"

tmpdir=$(realpath "$(mktemp -d "${CLICKHOUSE_TMP}/05571.XXXXXX")")
trap 'rm -rf "$tmpdir"' EXIT

cd "$CUR_DIR/data_iceberg/dv_puffin_footer" || exit 1

echo 'unknown_range'
expect_violation "SELECT fruit, count FROM icebergLocal('unknown_range') ORDER BY ALL"

echo 'same_name_swapped'
expect_violation "SELECT fruit, count FROM icebergLocal('same_name_swapped') ORDER BY ALL"

echo 'nested_suffix'
$CLICKHOUSE_LOCAL -q "SELECT fruit, count FROM icebergLocal('nested_suffix') ORDER BY ALL" 2>&1 | grep -c "data file 'nested_suffix/data/a/data.parquet' points at the blob at offset 46 .*referenced-data-file. is 'nested_suffix/data/b/data/a/data.parquet'"

# The same table with the footer path of the vector of `data/b/data/a/data.parquet` under another root, which ends
# with the path of `data/a/data.parquet` below the table location.
echo 'nested_suffix_other_root'
mkdir -p "$tmpdir/other_root"
cp -r nested_suffix "$tmpdir/other_root/"
python3 - "$tmpdir"/other_root/nested_suffix/data/*.puffin <<'PY'
import json, struct, sys
data = open(sys.argv[1], "rb").read()
start = len(data) - 12 - struct.unpack("<i", data[-12:-8])[0]
footer = json.loads(data[start:-12])
blob = footer["blobs"][1]["properties"]
blob["referenced-data-file"] = "oldroot/" + blob["referenced-data-file"]
payload = json.dumps(footer).encode()
open(sys.argv[1], "wb").write(data[:start] + payload + struct.pack("<i", len(payload)) + data[-8:])
PY
(cd "$tmpdir/other_root" && expect_violation "SELECT fruit, count FROM icebergLocal('nested_suffix') ORDER BY ALL")

# A blob of another type in the same Puffin file is ignored.
echo 'mixed_blobs'
$CLICKHOUSE_LOCAL -q "SELECT fruit, count FROM icebergLocal('mixed_blobs') ORDER BY ALL"

echo 'duplicate_range'
$CLICKHOUSE_LOCAL -q "SELECT fruit, count FROM icebergLocal('duplicate_range') ORDER BY ALL" 2>&1 | grep -o -m1 'describes two blobs at offset 4 and size 44'

# Iceberg writers put all vectors of one write into one Puffin file, so its footer can exceed the 16 MiB limit of the
# `Puffin` format. The table is `iceberg_v3_deletion_vector` with a 17 MiB property added to its Puffin footer.
echo 'large_footer'
mkdir -p "$tmpdir/$T"
cp -r "$CUR_DIR/data_iceberg/sirius/$T/iceberg_v3_deletion_vector" "$tmpdir/$T/"
python3 - "$tmpdir/$T"/iceberg_v3_deletion_vector/data/*.puffin <<'PY'
import json, struct, sys
data = open(sys.argv[1], "rb").read()
start = len(data) - 12 - struct.unpack("<i", data[-12:-8])[0]
footer = json.loads(data[start:-12])
footer["properties"]["padding"] = "x" * (17 << 20)
payload = json.dumps(footer).encode()
open(sys.argv[1], "wb").write(data[:start] + payload + struct.pack("<i", len(payload)) + data[-8:])
PY
cd "$tmpdir" || exit 1
$CLICKHOUSE_LOCAL -q "SELECT fruit, count FROM icebergLocal('$T/iceberg_v3_deletion_vector') ORDER BY ALL"
$CLICKHOUSE_LOCAL -q "SELECT count() FROM icebergLocal('$T/iceberg_v3_deletion_vector')"
