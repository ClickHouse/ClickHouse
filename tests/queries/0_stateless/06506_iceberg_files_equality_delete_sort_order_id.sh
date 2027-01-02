#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs Avro and Parquet, which the fasttest build lacks.

# `system.iceberg_files` shows the `sort_order_id` that the manifest entry of an equality delete file has, as it does for a
# data file.
# The fixture `eq_deletes_table` is described in data_minio/deletes_db/README.md. Its manifests give every data and
# equality delete file the order id 0, and the position delete files none, so the position delete line does not check that
# readers ignore the field for position delete files, as the spec requires.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

cd "$CUR_DIR/data_minio/deletes_db" || exit 1

$CLICKHOUSE_LOCAL -q "
CREATE TABLE eq_deletes_table ENGINE = IcebergLocal('eq_deletes_table');
SELECT content, sort_order_id, count() FROM system.iceberg_files WHERE table = 'eq_deletes_table' GROUP BY ALL ORDER BY ALL;
"
