#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: `Lance` requires the Rust build.
# Tag no-msan: `Lance` is disabled in MSan builds, because the `ring` crate does not build with MSan.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Like the `file` table function, `clickhouse-local` reads a local `Lance` dataset at any path,
# not only inside its current directory.
work_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_work"
rm -rf "${work_dir:?}"
trap 'rm -rf "${work_dir:?}"' EXIT
mkdir -p "${work_dir}"

dataset="${CUR_DIR}/data_lance/basic.lance"
cd "${work_dir}" || exit 1

${CLICKHOUSE_LOCAL} --enable_lance=1 --query "SELECT count() FROM lanceLocal('${dataset}')"
${CLICKHOUSE_LOCAL} --enable_lance=1 --query "DESCRIBE lanceLocal('${dataset}') FORMAT Null"
${CLICKHOUSE_LOCAL} --enable_lance=1 --query "
    CREATE TABLE t ENGINE = LanceLocal('${dataset}');
    SELECT count() FROM t;"
