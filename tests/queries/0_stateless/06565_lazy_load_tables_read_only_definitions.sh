#!/usr/bin/env bash

# In a database with `lazy_load_tables = 1` on a read-only disk, the definition of a table is read when the table is
# accessed. The number of definitions that a step has read is printed after its result.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${work_dir}"
mkdir -p "${work_dir}"
echo 1 > "${work_dir}/log.csv"

DB_UUID='0e2a7b8c-6f0d-4b57-9a53-000000006565'
T_UUID='0e2a7b8c-6f0d-4b57-9a53-000000016565'
DETACHED_UUID='0e2a7b8c-6f0d-4b57-9a53-000000026565'
TS_DB_UUID='0e2a7b8c-6f0d-4b57-9a53-000000036565'
TS_UUID='0e2a7b8c-6f0d-4b57-9a53-000000046565'
OTHER_DB_UUID='0e2a7b8c-6f0d-4b57-9a53-000000056565'
LOG_DB_UUID='0e2a7b8c-6f0d-4b57-9a53-000000066565'
DISK="type = object_storage, object_storage_type = local, metadata_type = plain_rewritable"
WRITER_DB_DISK="disk(${DISK}, path = '${work_dir}/meta/')"
READER_DB_DISK="disk(readonly = true, ${DISK}, path = '${work_dir}/meta/')"
DATA_DISK="disk(${DISK}, path = '${work_dir}/data/')"

# Every argument is a step that starts with `SELECT '-- <title>'`. The database is attached again between two steps, so
# every step starts with no definition read. All steps run in one process: the first stack trace that a process prints
# takes many seconds in a build with sanitizers.
function reader()
{
    local log="${work_dir}/reader.log" queries="$1" step
    for step in "${@:2}"
    do
        queries+=$'\n'"DETACH DATABASE db; ATTACH DATABASE db; ${step}"
    done
    rm -f "${log}"
    ${CLICKHOUSE_LOCAL} --path "${work_dir}/reader" --log-level=test --server_logs_file="${log}" --ignore-error \
        --calculate_text_stack_trace=0 --query_kind="${QUERY_KIND:-initial_query}" --query "${queries}" \
        -- --custom_local_disks_base_directory="${work_dir}/" --user_files_path="${work_dir}/" ${USERS_CONFIG:+--users_config="${USERS_CONFIG}"} \
        < /dev/null > "${work_dir}/stdout" 2> "${work_dir}/stderr"
    awk '
        FNR == NR && /executeQuery: \(from .*SELECT .-- / { ++step }
        FNR == NR && /Read object: .*\.sql$/ { ++reads[step] }
        FNR == NR { next }
        /^-- / && printed++ { print "definitions read: " reads[printed - 1] + 0 }
        { print }
        END { print "definitions read: " reads[printed] + 0 }' "${log}" "${work_dir}/stdout"
    grep -o -E '\([A-Z]+(_[A-Z]+)+\)|The query succeeded but .* was expected' "${work_dir}/stderr"
}

${CLICKHOUSE_LOCAL} --path "${work_dir}/writer" --query "
SET enable_time_series_table = 1;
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
CREATE TABLE db.detached UUID '${DETACHED_UUID}' (x UInt64) ENGINE = Memory;
DETACH TABLE db.detached PERMANENTLY;
CREATE DATABASE ts_db UUID '${TS_DB_UUID}' ENGINE = Atomic SETTINGS disk = ${WRITER_DB_DISK};
CREATE DATABASE other_db UUID '${OTHER_DB_UUID}' ENGINE = Atomic SETTINGS disk = ${WRITER_DB_DISK};
CREATE TABLE ts_db.ts UUID '${TS_UUID}' ENGINE = TimeSeries;
CREATE TABLE ts_db.exchanged (x UInt64) ENGINE = Memory;
RENAME TABLE ts_db.\`.inner_id.tags.${TS_UUID}\` TO ts_db.renamed;
EXCHANGE TABLES ts_db.\`.inner_id.samples.${TS_UUID}\` AND ts_db.exchanged;
RENAME TABLE ts_db.\`.inner_id.metricfamilies.${TS_UUID}\` TO other_db.moved;
CREATE DATABASE log_db UUID '${LOG_DB_UUID}' ENGINE = Atomic SETTINGS disk = ${WRITER_DB_DISK};
CREATE TABLE log_db.log (x UInt64) ENGINE = FileLog('${work_dir}/log.csv', 'CSV');
CREATE TABLE log_db.lines (x UInt64) ENGINE = Memory;
CREATE MATERIALIZED VIEW log_db.mv TO log_db.lines AS SELECT x FROM log_db.log
" -- --custom_local_disks_base_directory="${work_dir}/" --user_files_path="${work_dir}/" < /dev/null

# A process that has loaded a table never gives its UUID to another one. So only the first step that loads `db.t` in a
# process can use the UUID of that table.
function create_table_with_uuid()
{
    echo "SELECT '-- a new table cannot take the UUID of $1';
        CREATE DATABASE other ENGINE = Atomic;
        CREATE TABLE other.c UUID '$2' (x UInt64) ENGINE = Memory; -- { serverError TABLE_ALREADY_EXISTS }
        DROP DATABASE other;"
}

function create_inner_table_with_uuid()
{
    echo "SELECT '-- a new inner table cannot take the UUID of $1';
        CREATE DATABASE other ENGINE = Atomic;
        CREATE TABLE other.src (x UInt64) ENGINE = Null;
        CREATE MATERIALIZED VIEW other.mv TO INNER UUID '$2' ENGINE = Memory AS SELECT x FROM other.src; -- { serverError TABLE_ALREADY_EXISTS }
        DROP DATABASE other;"
}

reader "
SELECT '-- attach';
ATTACH DATABASE db UUID '${DB_UUID}' ENGINE = Atomic SETTINGS disk = ${READER_DB_DISK}, lazy_load_tables = 1;
ATTACH DATABASE ts_db UUID '${TS_DB_UUID}' ENGINE = Atomic SETTINGS disk = ${READER_DB_DISK}, lazy_load_tables = 1;
ATTACH DATABASE other_db UUID '${OTHER_DB_UUID}' ENGINE = Atomic SETTINGS disk = ${READER_DB_DISK}, lazy_load_tables = 1;" \
    "$(create_table_with_uuid 'a table' "${T_UUID}")"

reader \
    "SELECT '-- no table of the database is needed';
    SELECT 1;" \
    "SELECT '-- only names are needed';
    SHOW TABLES FROM db NOT LIKE '.inner_id.%';
    SELECT replaceRegexpOne(word, '^.inner_id.*', '.inner_id') FROM system.completions WHERE context = 'table' AND belongs = 'db' ORDER BY word;" \
    "$(create_inner_table_with_uuid 'a table' "${T_UUID}")" \
    "SELECT '-- one table';
    SELECT sum(x) FROM db.t;" \
    "SELECT '-- one table with an escaped name';
    SELECT count() FROM db.\`a.b%c\`;" \
    "SELECT '-- a dictionary and its source';
    SELECT dictGet('db.dict', 'v', 1);" \
    "SELECT '-- a view and its inner table';
    SELECT count() FROM db.mv_inner;" \
    "SELECT '-- INSERT finds the views of the table';
    INSERT INTO db.src VALUES (10);
    SELECT * FROM db.dst;
    SELECT * FROM db.mv_inner;" \
    "SELECT '-- a direct SELECT from a streaming table finds its views';
    ATTACH DATABASE log_db UUID '${LOG_DB_UUID}' ENGINE = Atomic SETTINGS disk = ${READER_DB_DISK}, lazy_load_tables = 1;
    SELECT x FROM log_db.log SETTINGS stream_like_engine_allow_direct_select = 1; -- { serverError QUERY_NOT_ALLOWED }
    DROP DATABASE log_db;" \
    "SELECT '-- system.columns needs all tables';
    SELECT uniqExact(table) FROM system.columns WHERE database = 'db';" \
    "SELECT '-- system.dictionaries needs all tables';
    SELECT name FROM system.dictionaries WHERE database = 'db';" \
    "SELECT '-- system.dictionaries reads only what the filter needs';
    SELECT name FROM system.dictionaries WHERE database = 'default';
    SELECT name FROM system.dictionaries WHERE database = 'db' AND name = 'dict';" \
    "SELECT '-- RENAME DATABASE checks all tables';
    RENAME DATABASE db TO db2; -- { serverError HAVE_DEPENDENT_OBJECTS }" \
    "SELECT '-- RENAME DATABASE without the check';
    SET check_table_dependencies = 0;
    RENAME DATABASE db TO db2;
    SELECT sum(x) FROM db2.t;
    RENAME DATABASE db2 TO db;
    SET check_table_dependencies = 1;" \
    "SELECT '-- a permanently detached table';
    SELECT table, is_permanently, uuid = '${DETACHED_UUID}' FROM system.detached_tables WHERE database = 'db';" \
    "$(create_table_with_uuid 'a permanently detached table' "${DETACHED_UUID}")" \
    "$(create_inner_table_with_uuid 'a permanently detached table' "${DETACHED_UUID}")" \
    "SELECT '-- nothing to check: the UUID is generated, or the table exists already';
    CREATE DATABASE other ENGINE = Atomic;
    CREATE TABLE other.a (x UInt64) ENGINE = Memory;
    CREATE OR REPLACE TABLE other.a (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE other.b ENGINE = Memory AS SELECT 1 AS x;
    DETACH TABLE other.a SYNC;
    ATTACH TABLE other.a;
    CREATE TABLE IF NOT EXISTS other.a UUID '${T_UUID}' (x UInt64) ENGINE = Memory;
    DROP DATABASE other;"

dst_sql=$(find "${work_dir}/meta" -name 'dst.sql')
detached_sql=$(find "${work_dir}/meta" -name 'detached.sql')
cp "${dst_sql}" "${work_dir}/dst"
cp "${detached_sql}" "${work_dir}/detached"
echo garbage > "${work_dir}/broken"
# These definitions can be parsed, but the table cannot be loaded.
sed 's/UInt64/UInt65/' "${work_dir}/dst" > "${work_dir}/unknown_type"
sed "s/UInt64/UInt65 DEFAULT joinGet('other.source', 'x', 1)/" "${work_dir}/dst" > "${work_dir}/unknown_type_with_dependency"

# The query that replaces a definition.
function put()
{
    echo "SELECT * FROM file('${work_dir}/$1', RawBLOB) INTO OUTFILE '$2' TRUNCATE FORMAT RawBLOB;"
}

function print_what_is_shown()
{
    if grep -q 'dst' "${work_dir}/stderr"; then echo 'name: yes'; else echo 'name: no'; fi
    if grep -q 'UInt65' "${work_dir}/stderr"; then echo 'reason: yes'; else echo 'reason: no'; fi
}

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
                <query>GRANT SELECT ON ts_db.*</query>
            </grants>
        </default>
    </users>
</clickhouse>
EOF

# The name of the table is not in these queries.
cp "${work_dir}/unknown_type" "${dst_sql}"
USERS_CONFIG="${work_dir}/users.xml" reader "
SELECT '-- system.tables reads only the definitions of the tables that the user may see';
SELECT name, engine FROM system.tables WHERE database = 'db' ORDER BY name;
SELECT '-- a user who may not see the table does not get its name and the reason of a failed load';
INSERT INTO db.src VALUES (1);
SELECT name FROM system.dictionaries WHERE database = 'db';
SELECT count() FROM system.columns WHERE database = 'db'"
print_what_is_shown
# The query can run with full rights, but it is not known who gets the error.
QUERY_KIND=secondary_query reader "
SELECT '-- a query from another server does not get them';
INSERT INTO db.src VALUES (1)"
print_what_is_shown

echo '-- the log lines for the client do not name the tables that are loaded for the query'
# The views of `db.src` need more rights, so this INSERT fails after all tables are loaded.
cp "${work_dir}/dst" "${dst_sql}"
${CLICKHOUSE_LOCAL} --path "${work_dir}/reader" --calculate_text_stack_trace=0 --ignore-error \
    --query "SET send_logs_level = 'test'; SELECT count() FROM ts_db.ts; INSERT INTO db.src VALUES (1)" \
    -- --custom_local_disks_base_directory="${work_dir}/" --users_config="${work_dir}/users.xml" < /dev/null 2> "${work_dir}/stderr"
grep -c 'executeQuery: (from .*INSERT INTO db\.src' "${work_dir}/stderr"
grep -c 'load table db\.\|\.sql' "${work_dir}/stderr"

cp "${work_dir}/broken" "${dst_sql}"
reader \
    "SELECT '-- a broken definition';
    SELECT 1;" \
    "SELECT '-- it is needed';
    SELECT * FROM db.dst;" \
    "SELECT '-- DETACH TABLE needs it';
    DETACH TABLE db.dst;" \
    "SELECT '-- DETACH DATABASE does not need it';
    DETACH DATABASE db;
    SELECT count() FROM system.databases WHERE name = 'db';
    ATTACH DATABASE db;" \
    "SELECT '-- a database takes the UUID of a table, and the table cannot be loaded until that database is dropped';
    CREATE DATABASE other UUID '${T_UUID}' ENGINE = Atomic;
    SELECT count() FROM db.t; -- { serverError ASYNC_LOAD_WAIT_FAILED }
    DROP DATABASE other;
    SELECT count() FROM db.t;" \
    "SELECT '-- a broken definition of a detached table';
    $(put dst "${dst_sql}")
    $(put broken "${detached_sql}")
    CREATE DATABASE other ENGINE = Atomic;
    CREATE TABLE other.c UUID '${DETACHED_UUID}' (x UInt64) ENGINE = Memory; -- { serverError INCORRECT_QUERY }
    DROP DATABASE other;
    $(put detached "${detached_sql}")" \
    "SELECT '-- a failed load is tried again';
    $(put unknown_type "${dst_sql}")
    SELECT count() FROM db.dst; -- { serverError ASYNC_LOAD_WAIT_FAILED }
    $(put dst "${dst_sql}")
    SELECT count() FROM db.dst;" \
    "SELECT '-- the version that cannot be loaded depends on another table, the repaired one does not';
    $(put unknown_type_with_dependency "${dst_sql}")
    CREATE DATABASE other ENGINE = Atomic;
    CREATE TABLE other.source (x UInt64) ENGINE = Memory;
    SELECT count() FROM db.dst; -- { serverError ASYNC_LOAD_WAIT_FAILED }
    DROP TABLE other.source; -- { serverError HAVE_DEPENDENT_OBJECTS }
    $(put dst "${dst_sql}")
    SELECT count() FROM db.dst;
    DROP TABLE other.source;
    DROP DATABASE other;" \
    "SELECT '-- a table that cannot be loaded can be detached';
    $(put unknown_type "${dst_sql}")
    DETACH TABLE db.dst;
    SELECT uniqExact(table) FROM system.columns WHERE database = 'db';" \
    "SELECT '-- also after a failed load';
    SELECT count() FROM db.dst; -- { serverError ASYNC_LOAD_WAIT_FAILED }
    DETACH TABLE db.dst;
    EXISTS TABLE db.dst;" \
    "SELECT '-- a user who may see the table gets its name and the reason of a failed load';
    INSERT INTO db.src VALUES (1);" \
    "SELECT '-- DROP DATABASE reads the definition of the detached table';
    $(put broken "${dst_sql}")
    DROP DATABASE db;
    SELECT count() FROM system.databases WHERE name = 'db';"
print_what_is_shown
grep -c 'garbage' "${work_dir}/stderr"

reader "
SELECT '-- inner tables of a TimeSeries table that were renamed, exchanged, or moved to another database';
INSERT INTO ts_db.ts (metric_name, samples, metric_family, help) VALUES ('m', [('2100-01-01 00:00:00', 1)], 'm', 'text');
DETACH DATABASE ts_db;
DETACH DATABASE other_db;
ATTACH DATABASE ts_db;
ATTACH DATABASE other_db;
SELECT '-- SELECT finds them too';
SELECT metric_name, length(samples), help FROM ts_db.ts"

rm -rf "${work_dir}"
