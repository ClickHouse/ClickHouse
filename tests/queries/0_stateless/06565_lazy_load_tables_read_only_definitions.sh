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
T_UUID='0e2a7b8c-6f0d-4b57-9a53-000000016565'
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
    ${CLICKHOUSE_LOCAL} --path "${work_dir}/reader" --log-level=test --server_logs_file="${log}" \
        --query_kind="${QUERY_KIND:-initial_query}" --query "$1" \
        -- --custom_local_disks_base_directory="${work_dir}/" "${@:2}" < /dev/null 2> "${work_dir}/stderr"
    grep -o -E '\([A-Z]+(_[A-Z]+)+\)|The query succeeded but .* was expected' "${work_dir}/stderr"
    echo "definitions read: $(grep -c 'Read object: .*\.sql$' "${log}")"
}

writer "
CREATE DATABASE db UUID '${DB_UUID}' ENGINE = Atomic SETTINGS disk = ${WRITER_DB_DISK};
CREATE TABLE db.t UUID '${T_UUID}' (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS disk = ${DATA_DISK};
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

echo '-- RENAME DATABASE checks all tables'
reader "RENAME DATABASE db TO db2"
reader "
SET check_table_dependencies = 0;
RENAME DATABASE db TO db2;
SELECT sum(x) FROM db2.t;
RENAME DATABASE db2 TO db"

echo '-- a new table cannot take the UUID of a table of the database'
function create_with_uuid_of_t()
{
    reader "
        CREATE DATABASE other ENGINE = Atomic;
        CREATE TABLE other.c UUID '${T_UUID}' (x UInt64) ENGINE = Memory; -- { serverError TABLE_ALREADY_EXISTS }
        DROP DATABASE other"
    reader "
        CREATE DATABASE other ENGINE = Atomic;
        CREATE TABLE other.src (x UInt64) ENGINE = Null;
        CREATE MATERIALIZED VIEW other.mv TO INNER UUID '${T_UUID}' ENGINE = Memory AS SELECT x FROM other.src; -- { serverError TABLE_ALREADY_EXISTS }
        DROP DATABASE other"
}
create_with_uuid_of_t
# Nothing to check: the UUID is generated, or the table exists already.
reader "
CREATE DATABASE other ENGINE = Atomic;
CREATE TABLE other.a (x UInt64) ENGINE = Memory;
CREATE OR REPLACE TABLE other.a (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE other.b ENGINE = Memory AS SELECT 1 AS x;
DETACH TABLE other.a SYNC;
ATTACH TABLE other.a;
CREATE TABLE IF NOT EXISTS other.a UUID '${T_UUID}' (x UInt64) ENGINE = Memory;
DROP DATABASE other"

echo '-- a database can take it, and the table cannot be loaded until that database is dropped'
reader "
CREATE DATABASE other UUID '${T_UUID}' ENGINE = Atomic;
SELECT count() FROM db.t; -- { serverError ASYNC_LOAD_WAIT_FAILED }
DROP DATABASE other;
SELECT count() FROM db.t"

echo '-- a permanently detached table'
writer "DETACH TABLE db.t PERMANENTLY"
reader "SHOW TABLES FROM db LIKE 't'"
reader "SELECT table, is_permanently, uuid != toUUID('00000000-0000-0000-0000-000000000000') FROM system.detached_tables WHERE database = 'db'"

create_with_uuid_of_t
t_sql=$(find "${work_dir}/meta" -name 't.sql')
cp "${t_sql}" "${work_dir}/t.saved"
echo garbage > "${t_sql}"
reader "
CREATE DATABASE other ENGINE = Atomic;
CREATE TABLE other.c UUID '${T_UUID}' (x UInt64) ENGINE = Memory; -- { serverError INCORRECT_QUERY }
DROP DATABASE other"
cp "${work_dir}/t.saved" "${t_sql}"

dst_sql=$(find "${work_dir}/meta" -name 'dst.sql')
cp "${dst_sql}" "${work_dir}/dst.saved"

# The definition can be parsed, but the table cannot be loaded.
function use_unknown_type_in_dst()
{
    sed -i 's/UInt64/UInt65/' "${dst_sql}"
}

echo '-- a failed load is tried again'
use_unknown_type_in_dst
reader "
SELECT count() FROM db.dst; -- { serverError ASYNC_LOAD_WAIT_FAILED }
SELECT * FROM file('${work_dir}/dst.saved', RawBLOB) INTO OUTFILE '${dst_sql}' TRUNCATE FORMAT RawBLOB;
SELECT count() FROM db.dst"

# The version that cannot be loaded depends on another table, the repaired one does not.
sed -i "s/UInt64/UInt65 DEFAULT joinGet('other.source', 'x', 1)/" "${dst_sql}"
reader "
CREATE DATABASE other ENGINE = Atomic;
CREATE TABLE other.source (x UInt64) ENGINE = Memory;
SELECT count() FROM db.dst; -- { serverError ASYNC_LOAD_WAIT_FAILED }
DROP TABLE other.source; -- { serverError HAVE_DEPENDENT_OBJECTS }
SELECT * FROM file('${work_dir}/dst.saved', RawBLOB) INTO OUTFILE '${dst_sql}' TRUNCATE FORMAT RawBLOB;
SELECT count() FROM db.dst;
DROP TABLE other.source;
DROP DATABASE other"

echo '-- only a user who may see the table gets its name and the reason of a failed load'
use_unknown_type_in_dst
cat > "${work_dir}/users.xml" <<'EOF'
<clickhouse>
    <profiles><default></default></profiles>
    <quotas><default></default></quotas>
    <users>
        <default>
            <password></password>
            <networks><ip>::/0</ip></networks>
            <profile>default</profile>
            <quota>default</quota>
            <grants>
                <query>GRANT INSERT ON db.src</query>
                <query>GRANT SHOW DICTIONARIES ON db.*</query>
                <query>GRANT SELECT ON system.dictionaries</query>
            </grants>
        </default>
    </users>
</clickhouse>
EOF

function print_what_is_shown()
{
    if grep -q 'dst' "${work_dir}/stderr"; then echo 'name: yes'; else echo 'name: no'; fi
    if grep -q 'UInt65' "${work_dir}/stderr"; then echo 'reason: yes'; else echo 'reason: no'; fi
}

# The name of the table is not in these queries.
reader "INSERT INTO db.src VALUES (1)"
print_what_is_shown
for query in \
    "INSERT INTO db.src VALUES (1)" \
    "SELECT name FROM system.dictionaries WHERE database = 'db'" \
    "SELECT count() FROM system.columns WHERE database = 'db'"
do
    reader "${query}" --users_config="${work_dir}/users.xml"
    print_what_is_shown
done
# A query from another server can run with full rights, but it is not known who gets the error.
QUERY_KIND=secondary_query reader "INSERT INTO db.src VALUES (1)"
print_what_is_shown

echo '-- the log lines for the client do not name the tables that INSERT loads'
# The views of `db.src` need more rights, so this INSERT fails after all tables are loaded.
cp "${work_dir}/dst.saved" "${dst_sql}"
${CLICKHOUSE_LOCAL} --path "${work_dir}/reader" --query "SET send_logs_level = 'trace'; INSERT INTO db.src VALUES (1)" \
    -- --custom_local_disks_base_directory="${work_dir}/" --users_config="${work_dir}/users.xml" < /dev/null 2> "${work_dir}/stderr"
grep -c 'executeQuery: (from .*INSERT INTO db\.src' "${work_dir}/stderr"
grep -c 'load table db\.' "${work_dir}/stderr"

echo '-- a table that cannot be loaded can be detached'
use_unknown_type_in_dst
reader "
DETACH TABLE db.dst;
SELECT uniqExact(table) FROM system.columns WHERE database = 'db'"
reader "
SELECT count() FROM db.dst; -- { serverError ASYNC_LOAD_WAIT_FAILED }
DETACH TABLE db.dst;
EXISTS TABLE db.dst"

echo '-- system.dictionaries reads only what the filter needs'
reader "SELECT name FROM system.dictionaries WHERE database = 'default'"
reader "SELECT name FROM system.dictionaries WHERE database = 'db' AND name = 'dict'"

echo '-- a broken definition'
echo garbage > "${dst_sql}"
reader "SELECT 1"
reader "SELECT * FROM db.dst"
grep -c 'garbage' "${work_dir}/stderr"
reader "DETACH TABLE db.dst"
grep -c 'garbage' "${work_dir}/stderr"
reader "DETACH DATABASE db; SELECT count() FROM system.databases WHERE name = 'db'"
# It reads the definition of the permanently detached table.
reader "DROP DATABASE db; SELECT count() FROM system.databases WHERE name = 'db'"

rm -rf "${work_dir}"
