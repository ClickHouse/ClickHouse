#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: `Lance` requires the Rust build.
# Tag no-msan: `Lance` is disabled in MSan builds, because the `ring` crate does not build with MSan.

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `Lance` is experimental: every client call in this test has to opt in explicitly.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_lance=1"

SOURCE_DIR="${CUR_DIR}/data_lance"
FIXTURE_DIR="${CLICKHOUSE_USER_FILES_UNIQUE}/data_lance"
BASIC_DIR="${FIXTURE_DIR}/basic.lance"
EVOLVED_DIR="${FIXTURE_DIR}/evolved.lance"

# The schema of `evolved.lance` changes between its versions:
#   1: id int32 not null, name string not null, score float, tag string
#   2: the column `tag` is dropped
#   3: the column `score` is changed to double
#   4: the column `extra` (int64 not null) is added
# The manifest of version N is `_versions/<2^64 - 1 - N>.manifest`. The dataset starts at version 1 here:
# the manifests of the later versions are added after the table is created.
FIRST_MANIFEST="18446744073709551614.manifest"

rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE:?}"
mkdir -p "${FIXTURE_DIR}"
cp -R "${SOURCE_DIR}/basic.lance" "${BASIC_DIR}"
cp -R "${SOURCE_DIR}/evolved.lance" "${EVOLVED_DIR}"
find "${EVOLVED_DIR}/_versions" -name '*.manifest' ! -name "${FIRST_MANIFEST}" -delete
trap 'rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE:?}"' EXIT

# Prints the part of the exception message of a failed query that matches the pattern.
function expect_exception()
{
    ${CLICKHOUSE_CLIENT} --query "$1" 2>&1 | grep -o -m1 "$2" || echo "FAIL: no '$2' for the query: $1"
}

echo "A table with a subset of the columns of the dataset keeps its columns"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE lance_subset (score Nullable(Float32), id Int32)
    ENGINE = LanceLocal('${BASIC_DIR}')"
# The second query checks that the first one did not replace the columns of the table.
${CLICKHOUSE_CLIENT} --query "SELECT * FROM lance_subset ORDER BY id FORMAT TSVWithNamesAndTypes"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM lance_subset ORDER BY id FORMAT TSVWithNamesAndTypes"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM lance_subset WHERE id > 1"
expect_exception "SELECT name FROM lance_subset" "UNKNOWN_IDENTIFIER"

echo "The columns are reloaded from the dataset on request"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE lance_reloaded (score Nullable(Float32), id Int32)
    ENGINE = LanceLocal('${BASIC_DIR}')"
${CLICKHOUSE_CLIENT} --lance_reload_schema_for_consistency=1 --query "
    SELECT * FROM lance_reloaded ORDER BY id FORMAT TSVWithNamesAndTypes"

echo "A table does not follow the schema changes of the dataset"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE lance_evolved ENGINE = LanceLocal('${EVOLVED_DIR}')"
${CLICKHOUSE_CLIENT} --query "SELECT *, _data_lake_snapshot_version FROM lance_evolved ORDER BY id FORMAT TSVWithNamesAndTypes"
cp "${SOURCE_DIR}/evolved.lance/_versions/"*.manifest "${EVOLVED_DIR}/_versions/"
# No column is read to count the rows.
${CLICKHOUSE_CLIENT} --query "SELECT count(), max(_data_lake_snapshot_version) FROM lance_evolved"
# These columns did not change.
${CLICKHOUSE_CLIENT} --query "SELECT id, name FROM lance_evolved ORDER BY id"
${CLICKHOUSE_CLIENT} --query "SELECT id FROM lance_evolved WHERE lower(name) = 'b'"
# A column that is missing from the dataset version or has another type there is refused,
# whether the query reads it or only filters by it.
MISSING="Column \`tag\` does not exist in version 4 of the Lance dataset"
RETYPED="Column \`score\` has type \`Nullable(Float32)\` in the table, but type \`Nullable(Float64)\` in version 4 of the Lance dataset"
expect_exception "SELECT tag FROM lance_evolved" "${MISSING}"
expect_exception "SELECT count() FROM lance_evolved WHERE tag = 'x'" "${MISSING}"
expect_exception "SELECT id FROM lance_evolved WHERE lower(tag) = 'x'" "${MISSING}"
expect_exception "SELECT score FROM lance_evolved" "${RETYPED}"
expect_exception "SELECT id FROM lance_evolved WHERE score > 1" "${RETYPED}"
expect_exception "SELECT id FROM lance_evolved WHERE score + 1 > 1" "${RETYPED}"
# A column added to the dataset is not a column of the table.
expect_exception "SELECT extra FROM lance_evolved" "UNKNOWN_IDENTIFIER"
${CLICKHOUSE_CLIENT} --lance_reload_schema_for_consistency=1 --query "
    SELECT * FROM lance_evolved ORDER BY id FORMAT TSVWithNamesAndTypes"

${CLICKHOUSE_CLIENT} --query "DROP TABLE lance_subset"
${CLICKHOUSE_CLIENT} --query "DROP TABLE lance_reloaded"
${CLICKHOUSE_CLIENT} --query "DROP TABLE lance_evolved"
