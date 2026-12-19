#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# The path of a sidecar of a V2 checkpoint is URI-encoded
# (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#sidecar-file-information):
# both readers of the transaction log read a sidecar whose name has a space.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="${CLICKHOUSE_USER_FILES_UNIQUE}_uri_encoded_sidecar"
rm -rf "$TABLE_PATH"
mkdir -p "$TABLE_PATH"
cp -r "$CUR_DIR/data_delta_lake/kernel_data/v2-checkpoints-json-with-last-checkpoint/." "$TABLE_PATH/"

SIDECAR='00000000000000000000.checkpoint.0000000001.0000000001.9167a758-dd93-4e52-8636-7cf5776eb10f.parquet'
mv "$TABLE_PATH/_delta_log/_sidecars/$SIDECAR" "$TABLE_PATH/_delta_log/_sidecars/sidecar with space.parquet"
CHECKPOINT=$(echo "$TABLE_PATH"/_delta_log/*.checkpoint.*.json)
sed -i "s/\"path\":\"$SIDECAR\"/\"path\":\"sidecar%20with%20space.parquet\"/" "$CHECKPOINT"
grep -c -F 'sidecar%20with%20space.parquet' "$CHECKPOINT"

for native in 0 1
do
    echo "native reader: $native"
    $CLICKHOUSE_LOCAL --allow_experimental_delta_lake_native_metadata_reader "$native" \
        --query "SELECT count() FROM deltaLakeLocal('$TABLE_PATH')"
done

rm -rf "$TABLE_PATH"
