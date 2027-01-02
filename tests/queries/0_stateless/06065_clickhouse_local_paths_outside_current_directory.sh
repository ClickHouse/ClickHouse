#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs the Avro and Parquet libraries, which the fast test does not build.

# https://github.com/ClickHouse/ClickHouse/issues/137849
# `clickhouse-local` accepts local paths that are not below its current directory.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Absolute, because the test changes the current directory.
BASE_DIR="$(cd "${CLICKHOUSE_TMP}" && pwd)/${CLICKHOUSE_TEST_UNIQUE_NAME}"
TABLE_PATH="${BASE_DIR}/warehouse/t"
DATA_DIR="${BASE_DIR}/data"

rm -rf "${BASE_DIR}"
mkdir -p "${BASE_DIR}/elsewhere" "${BASE_DIR}/warehouse" "${DATA_DIR}/logs" "${DATA_DIR}/attach" "${DATA_DIR}/attach_relative"
trap 'rm -rf "${BASE_DIR}"' EXIT

printf '1\n2\n' > "${DATA_DIR}/logs/a.tsv"
printf '1\tone\n2\ttwo\n' > "${DATA_DIR}/dict.tsv"
cat > "${DATA_DIR}/regexp.yaml" <<'EOF'
- regexp: 'a.c'
  name: 'matched'
EOF

# Neither the files nor their parent directory are below the current directory.
cd "${BASE_DIR}/elsewhere" || exit 1

echo "--- clickhouse-local: data lake table, create, insert, read"
${CLICKHOUSE_LOCAL} --allow_insert_into_iceberg 1 -q "
CREATE TABLE t (x Int32) ENGINE = IcebergLocal('${TABLE_PATH}');
INSERT INTO t VALUES (1), (2), (3);
SELECT sum(x) FROM t;" < /dev/null

echo "--- clickhouse-local: data lake table function"
${CLICKHOUSE_LOCAL} -q "
DESCRIBE icebergLocal('${TABLE_PATH}');
SELECT count(), sum(x) FROM icebergLocal('${TABLE_PATH}');" < /dev/null

echo "--- clickhouse-local: FileLog"
${CLICKHOUSE_LOCAL} -q "
CREATE TABLE f (x UInt8) ENGINE = FileLog('${DATA_DIR}/logs', 'TSV');
SELECT sum(x) FROM f SETTINGS stream_like_engine_allow_direct_select = 1;" < /dev/null

echo "--- clickhouse-local: dictionaries"
${CLICKHOUSE_LOCAL} -q "
CREATE DICTIONARY d (k UInt64, v String) PRIMARY KEY k
    SOURCE(FILE(PATH '${DATA_DIR}/dict.tsv' FORMAT 'TabSeparated')) LAYOUT(FLAT()) LIFETIME(0);
SELECT dictGet('d', 'v', toUInt64(2));
CREATE DICTIONARY r (regexp String, name String) PRIMARY KEY regexp
    SOURCE(YAMLRegExpTree(PATH '${DATA_DIR}/regexp.yaml')) LAYOUT(REGEXP_TREE) LIFETIME(0);
SELECT dictGet('r', 'name', 'abc');
CREATE TABLE src (k UInt64, v String) ENGINE = Memory;
INSERT INTO src VALUES (1, 'one'), (2, 'two');
CREATE DICTIONARY s (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 8192 PATH '${DATA_DIR}/ssd')) LIFETIME(0);
SELECT dictGet('s', 'v', toUInt64(1));" < /dev/null

echo "--- clickhouse-local: ATTACH TABLE FROM"
# ATTACH moves the directory into the database, so keep the database on the same filesystem.
${CLICKHOUSE_LOCAL} --path "${BASE_DIR}/local" -q "
ATTACH TABLE a FROM '${DATA_DIR}/attach' (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO a VALUES (3), (4);
SELECT sum(x) FROM a;
ATTACH TABLE b FROM '../data/attach_relative' (x UInt8) ENGINE = MergeTree ORDER BY x;
SELECT count() FROM b;" < /dev/null

echo "--- the server still requires user_files_path"
server_error()
{
    ${CLICKHOUSE_CLIENT} -q "$1" 2>&1 | grep -o -m1 -E 'PATH_ACCESS_DENIED|BAD_ARGUMENTS|SUPPORT_IS_DISABLED'
}
server_error "SELECT count() FROM icebergLocal('${TABLE_PATH}')"
server_error "CREATE TABLE f (x UInt8) ENGINE = FileLog('${DATA_DIR}/logs', 'TSV')"
server_error "CREATE DICTIONARY d (k UInt64, v String) PRIMARY KEY k
    SOURCE(FILE(PATH '${DATA_DIR}/dict.tsv' FORMAT 'TabSeparated')) LAYOUT(FLAT()) LIFETIME(0);
SELECT dictGet('d', 'v', toUInt64(2))"
server_error "CREATE DICTIONARY r (regexp String, name String) PRIMARY KEY regexp
    SOURCE(YAMLRegExpTree(PATH '${DATA_DIR}/regexp.yaml')) LAYOUT(REGEXP_TREE) LIFETIME(0);
SELECT dictGet('r', 'name', 'abc')"
server_error "CREATE TABLE src (k UInt64, v String) ENGINE = Memory;
CREATE DICTIONARY s (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 8192 PATH '${DATA_DIR}/ssd')) LIFETIME(0);
SELECT dictGet('s', 'v', toUInt64(1))"
# The server refuses ATTACH with a full definition.
server_error "ATTACH TABLE a FROM '${DATA_DIR}/attach_relative' (x UInt8) ENGINE = MergeTree ORDER BY x"

${CLICKHOUSE_CLIENT} -q "
DROP DICTIONARY IF EXISTS d;
DROP DICTIONARY IF EXISTS r;
DROP DICTIONARY IF EXISTS s;
DROP TABLE IF EXISTS src;"
