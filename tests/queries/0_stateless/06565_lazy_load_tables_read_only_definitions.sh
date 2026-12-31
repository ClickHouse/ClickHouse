#!/usr/bin/env bash

# In a database with `lazy_load_tables = 1` on a read-only disk, the definition of a table is read when the table is
# accessed. Every step below is a separate process, and the number of definitions it has read is printed after its result.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${work_dir}"
mkdir -p "${work_dir}"

DB_UUID='0e2a7b8c-6f0d-4b57-9a53-000000006565'
DISK="type = object_storage, object_storage_type = local, metadata_type = plain_rewritable"
WRITER_DB_DISK="disk(${DISK}, path = '${work_dir}/meta/')"
READER_DB_DISK="disk(readonly = true, ${DISK}, path = '${work_dir}/meta/')"
DATA_DISK="disk(${DISK}, path = '${work_dir}/data/')"

function writer()
{
    ${CLICKHOUSE_LOCAL} --path "${work_dir}/writer" --query "$1" -- --custom_local_disks_base_directory="${work_dir}/" < /dev/null
}

function reader()
{
    local log="${work_dir}/reader.log"
    rm -f "${log}"
    ${CLICKHOUSE_LOCAL} --path "${work_dir}/reader" --log-level=test --server_logs_file="${log}" --query "$1" \
        -- --custom_local_disks_base_directory="${work_dir}/" < /dev/null 2> "${work_dir}/stderr"
    grep -o -E '\([A-Z]+(_[A-Z]+)+\)' "${work_dir}/stderr"
    echo "definitions read: $(grep -c 'Read object: .*\.sql$' "${log}")"
}

writer "
CREATE DATABASE db UUID '${DB_UUID}' ENGINE = Atomic SETTINGS disk = ${WRITER_DB_DISK};
CREATE TABLE db.t (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = ${DATA_DISK};
INSERT INTO db.t VALUES (1), (2), (3);
CREATE TABLE db.\`a.b%c\` (x UInt64) ENGINE = Memory;
CREATE TABLE db.src (x UInt64) ENGINE = Null;
CREATE TABLE db.dst (x UInt64) ENGINE = Memory;
CREATE MATERIALIZED VIEW db.mv TO db.dst AS SELECT x + 1 AS x FROM db.src;
CREATE MATERIALIZED VIEW db.mv_inner ENGINE = Memory AS SELECT x FROM db.src;
CREATE TABLE db.dict_src (k UInt64, v String) ENGINE = MergeTree ORDER BY k SETTINGS disk = ${DATA_DISK};
INSERT INTO db.dict_src VALUES (1, 'one');
CREATE DICTIONARY db.dict (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(DB 'db' TABLE 'dict_src')) LAYOUT(FLAT) LIFETIME(0);
"

echo '-- attach'
reader "ATTACH DATABASE db UUID '${DB_UUID}' ENGINE = Atomic SETTINGS disk = ${READER_DB_DISK}, lazy_load_tables = 1"

echo '-- no table of the database is needed'
reader "SELECT 1"

echo '-- only names are needed'
reader "SHOW TABLES FROM db NOT LIKE '.inner_id.%'"
reader "SELECT replaceRegexpOne(word, '^.inner_id.*', '.inner_id') FROM system.completions WHERE context = 'table' AND belongs = 'db' ORDER BY word"

echo '-- one table'
reader "SELECT sum(x) FROM db.t"
reader "SELECT count() FROM db.\`a.b%c\`"
reader "SELECT sum(x) FROM db.t; DETACH DATABASE db; ATTACH DATABASE db; SELECT sum(x) FROM db.t"

echo '-- a dictionary and its source'
reader "SELECT dictGet('db.dict', 'v', 1)"

echo '-- a view and its inner table'
reader "SELECT count() FROM db.mv_inner"

echo '-- INSERT finds the views of the table'
reader "INSERT INTO db.src VALUES (10); SELECT * FROM db.dst; SELECT * FROM db.mv_inner"

echo '-- all tables'
reader "SELECT uniqExact(table) FROM system.columns WHERE database = 'db'"
reader "SELECT name FROM system.dictionaries WHERE database = 'db'"

echo '-- a permanently detached table'
writer "DETACH TABLE db.t PERMANENTLY"
reader "SHOW TABLES FROM db LIKE 't'"
reader "SELECT table, is_permanently, uuid != toUUID('00000000-0000-0000-0000-000000000000') FROM system.detached_tables WHERE database = 'db'"

echo '-- a broken definition'
find "${work_dir}/meta" -name 'dst.sql' -exec sh -c 'echo garbage > "$1"' _ {} \;
reader "SELECT 1"
reader "SELECT * FROM db.dst"
reader "DETACH DATABASE db; SELECT count() FROM system.databases WHERE name = 'db'"
# It reads the definition of the permanently detached table.
reader "DROP DATABASE db; SELECT count() FROM system.databases WHERE name = 'db'"

rm -rf "${work_dir}"
