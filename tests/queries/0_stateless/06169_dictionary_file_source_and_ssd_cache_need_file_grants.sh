#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# - no-fasttest: writes into user_files
# - no-replicated-database: its replicated access storage widens `GRANT READ ON FILE` to `READ` and `WRITE`
#   (https://github.com/ClickHouse/ClickHouse/issues/111402), so the `SSD_CACHE` denial with `READ` alone would not fire.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A dictionary is loaded with the global context, so `CREATE DICTIONARY` and `RESTORE` must require the grants on the
# files that its source reads (`READ ON FILE`) and its `ssd_cache` layout writes (`WRITE ON FILE`), as `file()` does.

db=${CLICKHOUSE_DATABASE}
cluster_db="${CLICKHOUSE_DATABASE}_on_cluster"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
dir="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -m --query "
        DROP DATABASE IF EXISTS ${cluster_db};
        DROP DICTIONARY IF EXISTS ${db}.d_file_src;
        DROP DICTIONARY IF EXISTS ${db}.d_ssd_src;
        DROP DICTIONARY IF EXISTS ${db}.d_file;
        DROP DICTIONARY IF EXISTS ${db}.d_yaml;
        DROP DICTIONARY IF EXISTS ${db}.d_ssd;
        DROP DICTIONARY IF EXISTS ${db}.d_ssd_complex;
        DROP DICTIONARY IF EXISTS ${db}.r_file;
        DROP DICTIONARY IF EXISTS ${db}.r_ssd;
        DROP DICTIONARY IF EXISTS ${db}.r_ssd_null;
        DROP DICTIONARY IF EXISTS ${db}.r_null;
        DROP USER IF EXISTS ${user};
    "
    rm -rf "${dir}"
}
trap cleanup EXIT
cleanup

mkdir -p "${dir}"
printf '7\tCROSS-USER-SECRET\n' > "${dir}/export.tsv"
printf -- "- regexp: 'key'\n  name: 'YAML-SECRET'\n" > "${dir}/tree.yaml"
printf 'WRITER-REPORT-DATA\n' > "${dir}/report.bin"
report_md5=$(md5sum < "${dir}/report.bin")

file_source="SOURCE(FILE(PATH '${dir}/export.tsv' FORMAT 'TabSeparated')) LAYOUT(FLAT()) LIFETIME(0)"
yaml_source="SOURCE(YAMLRegExpTree(PATH '${dir}/tree.yaml')) LAYOUT(regexp_tree) LIFETIME(0) SETTINGS(regexp_dict_allow_hyperscan = false)"
ssd_layout="LAYOUT(SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 262144 PATH '${dir}/report')) LIFETIME(MIN 1000 MAX 2000)"
complex_ssd_layout="LAYOUT(COMPLEX_KEY_SSD_CACHE(BLOCK_SIZE 4096 FILE_SIZE 262144 PATH '${dir}/report')) LIFETIME(MIN 1000 MAX 2000)"

${CLICKHOUSE_CLIENT} -m --query "
    CREATE TABLE src (k UInt64, v String) ENGINE = Memory;
    INSERT INTO src VALUES (1, 'one');
    CREATE DATABASE ${cluster_db};
    CREATE DICTIONARY d_file_src (k UInt64, v String) PRIMARY KEY k ${file_source};
    CREATE DICTIONARY d_ssd_src (k UInt64, v String) PRIMARY KEY k SOURCE(HTTP(URL 'http://127.0.0.1:1/' FORMAT 'TabSeparated')) ${ssd_layout};
    BACKUP TABLE ${db}.d_file_src, TABLE ${db}.d_ssd_src TO ${backup} FORMAT Null;
    CREATE USER ${user};
    GRANT CREATE DICTIONARY, DROP DICTIONARY, dictGet, SHOW DICTIONARIES ON ${db}.* TO ${user};
    GRANT CREATE DICTIONARY ON ${cluster_db}.* TO ${user};
    GRANT CLUSTER ON *.* TO ${user};
    GRANT SELECT ON ${db}.src TO ${user};
"
# Reading a `Disk(...)` backup location needs `READ ON DISK` only where that source exists: on a branch without it
# the location is not checked, and the grant would be a syntax error.
if [ "$(${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.privileges WHERE privilege = 'DISK'")" != "0" ]; then
    ${CLICKHOUSE_CLIENT} --query "GRANT READ ON DISK TO ${user}"
fi

# Prints the label and the missing grant only if the query is refused for that grant, and never prints the output.
function denied()
{
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "${user}" --distributed_ddl_output_mode=none --query "$2" 2>&1)
    if grep -q ACCESS_DENIED <<< "${output}" && grep -qF "grant $3" <<< "${output}"
    then
        echo "$1: ACCESS_DENIED $3"
    else
        echo "$1: UNEXPECTED"
    fi
}

function as_user()
{
    ${CLICKHOUSE_CLIENT} --user "${user}" --query "$1"
}

echo "--- the file is protected"
denied "file()" "SELECT * FROM file('${dir}/export.tsv', 'TabSeparated', 'k UInt64, v String')" "READ ON FILE"

echo "--- without the FILE grants"
denied "FILE source" "CREATE DICTIONARY ${db}.d_file (k UInt64, v String) PRIMARY KEY k ${file_source}" "READ ON FILE"
denied "YAMLRegExpTree source" "CREATE DICTIONARY ${db}.d_yaml (regexp String, name String) PRIMARY KEY regexp ${yaml_source}" "READ ON FILE"
denied "SSD_CACHE layout" "CREATE DICTIONARY ${db}.d_ssd (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src')) ${ssd_layout}" "WRITE ON FILE"
denied "COMPLEX_KEY_SSD_CACHE layout" "CREATE DICTIONARY ${db}.d_ssd_complex (k String, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src')) ${complex_ssd_layout}" "WRITE ON FILE"
denied "ON CLUSTER" "CREATE DICTIONARY ${cluster_db}.d_file ON CLUSTER test_shard_localhost (k UInt64, v String) PRIMARY KEY k ${file_source}" "READ ON FILE"
denied "RESTORE FILE source" "RESTORE TABLE ${db}.d_file_src AS ${db}.r_file FROM ${backup} FORMAT Null" "READ ON FILE"
denied "RESTORE SSD_CACHE layout" "RESTORE TABLE ${db}.d_ssd_src AS ${db}.r_ssd FROM ${backup} FORMAT Null" "WRITE ON FILE"
denied "RESTORE SSD_CACHE layout, source replaced by NULL" "RESTORE TABLE ${db}.d_ssd_src AS ${db}.r_ssd_null FROM ${backup} SETTINGS restore_replace_external_dictionary_source_to_null = 1, allow_different_table_def = 1 FORMAT Null" "WRITE ON FILE"
${CLICKHOUSE_CLIENT} --query "
    SELECT count() FROM system.dictionaries
    WHERE (database = '${db}' AND name IN ('d_file', 'd_yaml', 'd_ssd', 'd_ssd_complex', 'r_file', 'r_ssd', 'r_ssd_null')) OR database = '${cluster_db}'"
[ "$(md5sum < "${dir}/report.bin")" = "${report_md5}" ] && echo "report.bin unchanged"
ls "${dir}"
echo "--- a dictionary created with the grants loads for a reader without them"
as_user "SELECT dictGet('${db}.d_file_src', 'v', toUInt64(7))"

echo "--- a FILE source replaced by NULL reads no file"
as_user "RESTORE TABLE ${db}.d_file_src AS ${db}.r_null FROM ${backup} SETTINGS restore_replace_external_dictionary_source_to_null = 1, allow_different_table_def = 1 FORMAT Null"
${CLICKHOUSE_CLIENT} --query "SELECT create_table_query LIKE '%SOURCE(NULL())%' FROM system.tables WHERE database = '${db}' AND name = 'r_null'"

echo "--- with READ ON FILE"
${CLICKHOUSE_CLIENT} --query "GRANT READ ON FILE TO ${user}"
as_user "CREATE DICTIONARY ${db}.d_file (k UInt64, v String) PRIMARY KEY k ${file_source}"
as_user "SELECT dictGet('${db}.d_file', 'v', toUInt64(7))"
as_user "CREATE DICTIONARY ${db}.d_yaml (regexp String, name String) PRIMARY KEY regexp ${yaml_source}"
as_user "SELECT dictGet('${db}.d_yaml', 'name', 'key')"
denied "SSD_CACHE layout" "CREATE DICTIONARY ${db}.d_ssd (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src')) ${ssd_layout}" "WRITE ON FILE"
as_user "RESTORE TABLE ${db}.d_file_src AS ${db}.r_file FROM ${backup} FORMAT Null"
as_user "SELECT dictGet('${db}.r_file', 'v', toUInt64(7))"

echo "--- with WRITE ON FILE alone"
${CLICKHOUSE_CLIENT} --query "REVOKE READ ON FILE FROM ${user}"
${CLICKHOUSE_CLIENT} --query "GRANT WRITE ON FILE TO ${user}"
as_user "RESTORE TABLE ${db}.d_ssd_src AS ${db}.r_ssd FROM ${backup} FORMAT Null"
${CLICKHOUSE_CLIENT} --query "SELECT name FROM system.dictionaries WHERE database = '${db}' AND name = 'r_ssd'"
as_user "CREATE DICTIONARY ${db}.d_ssd (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(TABLE 'src')) ${ssd_layout}"
as_user "SELECT dictGet('${db}.d_ssd', 'v', toUInt64(1))"
