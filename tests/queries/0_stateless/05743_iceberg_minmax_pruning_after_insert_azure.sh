#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs Avro.

# Min/max pruning by the statistics an INSERT writes, both format versions, Azure storage.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./05743_iceberg_minmax_pruning_after_insert.lib
. "$CUR_DIR"/05743_iceberg_minmax_pruning_after_insert.lib

AZURE_URL='http://localhost:10000/devstoreaccount1'
AZURE_KEY='Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=='

for fv in 1 2; do
    table="t_azure_v${fv}"
    run "${table}" "IcebergAzure('${AZURE_URL}', 'cont', '${CLICKHOUSE_TEST_UNIQUE_NAME}/${table}/', 'devstoreaccount1', '${AZURE_KEY}')" "${fv}"
done

print_pruned_files
