#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Without `--path` or `--tmp`, `clickhouse local` locks a persistent data directory inside the home directory.
# Point HOME (and XDG_DATA_HOME) at a private directory, so that concurrent tests do not fight over that lock.
home_dir="${CLICKHOUSE_TMP}/home-${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${home_dir}"
mkdir -p "${home_dir}"
export HOME="${home_dir}"
export XDG_DATA_HOME=""

bin_dir="${CLICKHOUSE_TMP}/bin-${CLICKHOUSE_TEST_UNIQUE_NAME}"
binary_real=$(command -v "${CLICKHOUSE_BINARY}")
rm -rf "${bin_dir}"
mkdir -p "${bin_dir}"
ln -s "${binary_real}" "${bin_dir}/ch"
ln -s "${binary_real}" "${bin_dir}/chdb"

${bin_dir}/chdb --query "SELECT engine FROM system.databases WHERE name = currentDatabase()"
${bin_dir}/chdb --version | grep -o 'ClickHouse local version'

# The short name keeps `chdb` local even with `--host`, unlike `ch`, which becomes the client.
${bin_dir}/ch --host ${CLICKHOUSE_HOST} --port ${CLICKHOUSE_PORT_TCP} --query "SELECT engine FROM system.databases WHERE name = currentDatabase()"
${bin_dir}/chdb --host ${CLICKHOUSE_HOST} --port ${CLICKHOUSE_PORT_TCP} --query "SELECT 1" 2>&1 | grep -o 'UNRECOGNIZED_ARGUMENTS'

rm -rf "${bin_dir}" "${home_dir}"
