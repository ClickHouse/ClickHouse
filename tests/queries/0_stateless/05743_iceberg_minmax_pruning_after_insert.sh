#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs Avro.

# Min/max pruning by the statistics an INSERT writes, both format versions, local storage.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./05743_iceberg_minmax_pruning_after_insert.lib
. "$CUR_DIR"/05743_iceberg_minmax_pruning_after_insert.lib

LAKE="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"
trap 'rm -rf "${LAKE}"' EXIT

for fv in 1 2; do
    table="t_local_v${fv}"
    run "${table}" "IcebergLocal('${LAKE}/${table}/')" "${fv}"
done

print_pruned_files
